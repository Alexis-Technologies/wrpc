'use strict';

const { MessageChannel } = require('node:worker_threads');
const { describe, it, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');

class MockWebSocket {
  static last = null;
  // The subprotocol the mocked server selects: none unless a test says so —
  // 'wrpc.v2' is a 2.x server, 'wrpc.v1' a 1.0 one.
  static protocol = '';
  #listeners = new Map();

  constructor(url) {
    MockWebSocket.last = this;
    this.url = url;
    this.protocol = MockWebSocket.protocol;
    queueMicrotask(() => this.#emit('open'));
  }

  addEventListener(type, fn) {
    if (!this.#listeners.has(type)) this.#listeners.set(type, []);
    this.#listeners.get(type).push(fn);
  }

  #emit(type, payload) {
    for (const fn of this.#listeners.get(type) || []) {
      if (type === 'message') fn({ data: payload });
      else fn(payload);
    }
  }

  dispatchMessage(data) {
    this.#emit('message', data);
  }

  send(data) {
    this.sentData ??= [];
    this.sentData.push(data);
    this.#emit('send');
  }

  close() {
    this.#emit('close');
  }
}

globalThis.WebSocket = MockWebSocket;

const { WrpcClient } = require('../src/client.js');
const { WrpcClientProxy, ClientEventTransport } = require('../src/worker/index.js');
const { encodeAttachments, decodeAttachments } = require('../src/attachments.js');
const { chunkEncode, chunkDecode } = require('../src/chunks.js');
const { waitFor } = require('./helpers/wait.js');
const { recorder } = require('./helpers/recorder.js');

const { emitWarning } = process;
process.emitWarning = (warning, type, ...args) => {
  if (type === 'ExperimentalWarning') return;
  emitWarning(warning, type, ...args);
};
// Put back for whatever runs after this file in the same process.
after(() => {
  process.emitWarning = emitWarning;
});

const createSwEnv = () => {
  const listeners = [];
  return {
    listeners,
    addEventListener(type, fn) {
      listeners.push({ type, fn });
    },
    location: { protocol: 'http:', host: 'localhost:8020' },
    // `message` is what a ServiceWorker's self fires; `connect` is a
    // SharedWorker's, carrying the per-page port.
    dispatch(event, eventType = 'message') {
      for (const { type, fn } of listeners) {
        if (type === eventType) fn(event);
      }
    },
  };
};

const tick = () => new Promise((resolve) => setImmediate(resolve));
// A port hop is a macrotask or two: poll for what should arrive.
const until = (predicate) => waitFor(predicate, 'never arrived');

describe('WrpcClientProxy', () => {
  let savedSelf;

  after(() => {
    delete globalThis.self;
  });

  afterEach(() => {
    if (savedSelf !== undefined) {
      globalThis.self = savedSelf;
    } else {
      delete globalThis.self;
    }
  });

  it('should throw when not in a Service Worker context', () => {
    savedSelf = globalThis.self;
    delete globalThis.self;
    assert.throws(() => new WrpcClientProxy(), /WrpcClientProxy must run in a worker context/);
  });

  it('should construct when self is defined', () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    assert.doesNotThrow(() => new WrpcClientProxy());
  });

  it('should handle the wrpc:connect event', () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const { port1, port2 } = new MessageChannel();
    globalThis.self.dispatch({
      data: { type: 'wrpc:connect' },
      ports: [port2],
    });
    proxy.close();
    port1.close();
    port2.close();
  });

  it('should broadcast to all ports', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    globalThis.self.dispatch({
      data: { type: 'wrpc:connect' },
      ports: [ch1.port2],
    });
    globalThis.self.dispatch({
      data: { type: 'wrpc:connect' },
      ports: [ch2.port2],
    });
    const received = [];
    ch1.port1.onmessage = (e) => received.push({ port: 1, data: e.data });
    ch2.port1.onmessage = (e) => received.push({ port: 2, data: e.data });
    ch1.port1.start();
    ch2.port1.start();
    await proxy.open();
    MockWebSocket.last.dispatchMessage('payload');
    await new Promise((resolve) => setImmediate(resolve));
    assert.strictEqual(received.length, 2);
    assert.strictEqual(received[0].data, 'payload');
    assert.strictEqual(received[1].data, 'payload');
    proxy.close();
    ch1.port1.close();
    ch1.port2.close();
    ch2.port1.close();
    ch2.port2.close();
  });

  it('should handle the wrpc:online event', () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    let called = false;
    const original = WrpcClient.online;
    WrpcClient.online = () => {
      called = true;
    };
    globalThis.self.dispatch({ data: { type: 'wrpc:online' } });
    WrpcClient.online = original;
    assert(called);
    proxy.close();
  });

  it('should handle the wrpc:offline event', () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    let called = false;
    const original = WrpcClient.offline;
    WrpcClient.offline = () => {
      called = true;
    };
    globalThis.self.dispatch({ data: { type: 'wrpc:offline' } });
    WrpcClient.offline = original;
    assert(called);
    proxy.close();
  });

  it('should say a line of a control message that is none, and go on', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const log = recorder();
    const proxy = new WrpcClientProxy({ logger: log.writer });
    // Thrown out of the listener, each was an uncaught exception of the worker.
    assert.doesNotThrow(() => globalThis.self.dispatch({ data: { type: 'wrpc:bogus' } }));
    assert.doesNotThrow(() => globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [] }));
    assert.doesNotThrow(() => globalThis.self.dispatch({ data: { type: 'wrpc:connect' } }));
    assert.deepStrictEqual(
      log.all('proxy.control').map(({ type }) => type),
      ['wrpc:bogus', 'wrpc:connect', 'wrpc:connect'],
    );
    const { port1, port2 } = new MessageChannel();
    const received = [];
    port1.onmessage = (event) => received.push(event.data);
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
    port1.postMessage(JSON.stringify({ type: 'ping' }));
    await until(() => received.length === 1);
    proxy.close();
    port1.close();
  });

  it('should hear the pages of a SharedWorker that were there before it was made', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const first = new WrpcClientProxy();
    // The `connect` event of a page comes once, to whoever listens then.
    const conn = new MessageChannel();
    globalThis.self.dispatch({ ports: [conn.port2] }, 'connect');
    first.close();
    const second = new WrpcClientProxy();
    await second.open();
    const socket = MockWebSocket.last;
    const page = new MessageChannel();
    const received = [];
    page.port1.onmessage = (event) => received.push(event.data);
    conn.port1.postMessage({ type: 'wrpc:connect' }, [page.port2]);
    page.port1.postMessage(JSON.stringify({ type: 'ping' }));
    page.port1.postMessage(JSON.stringify({ type: 'call', id: 'late-1', method: 'x/y', args: {} }));
    await until(() => socket.sentData?.length === 1);
    assert.strictEqual(JSON.parse(socket.sentData[0]).id, 'late-1', 'the proxy that was closed took the page');
    assert.strictEqual(MockWebSocket.last, socket, 'the proxy that was closed dialled again');
    assert.deepStrictEqual(received, ['{"type":"pong"}'], 'one proxy answers, and only one');
    second.close();
    page.port1.close();
    conn.port1.close();
  });

  it('should reuse the existing connection on subsequent open() calls', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    await proxy.open();
    await assert.doesNotReject(proxy.open());
    proxy.close();
  });

  it('should skip reopening in open() while the connection is active', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    await proxy.open();
    const originalOpen = WrpcClient.prototype.open;
    let reopens = 0;
    WrpcClient.prototype.open = function (...args) {
      reopens++;
      return originalOpen.apply(this, args);
    };
    try {
      await proxy.open();
    } finally {
      WrpcClient.prototype.open = originalOpen;
    }
    assert.strictEqual(reopens, 0);
    proxy.close();
  });

  it('should forward port calls in #handleMessage and route responses back in #proxyPacket', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const { port1, port2 } = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
    await proxy.open();

    const received = [];
    port1.onmessage = (e) => received.push(e.data);
    port1.start();

    const callId = 'call-42';
    port1.postMessage(JSON.stringify({ type: 'call', id: callId, method: 'x/y', args: {} }));
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepStrictEqual(
      MockWebSocket.last.sentData.at(-1),
      JSON.stringify({ type: 'call', id: callId, method: 'x/y', args: {} }),
    );

    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'callback', id: callId, result: 42 }));
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepStrictEqual(JSON.parse(received.at(-1)), { type: 'callback', id: callId, result: 42 });

    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'event', name: 'unit/name', data: 1 }));
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepStrictEqual(JSON.parse(received.at(-1)), { type: 'event', name: 'unit/name', data: 1 });

    // The end of a stream no page holds and no page waits for is nobody's:
    // it used to go to every page, each of which had never heard of it.
    const before = received.length;
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'stream', id: 'no-such-call', status: 'end' }));
    await new Promise((resolve) => setImmediate(resolve));
    assert.strictEqual(received.length, before);

    proxy.close();
    port1.close();
    port2.close();
  });

  it('should take a SharedWorker wrpc:connect over the connection port, then a round trip', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const conn = new MessageChannel();
    const page = new MessageChannel();
    globalThis.self.dispatch({ ports: [conn.port2] }, 'connect');
    conn.port1.postMessage({ type: 'wrpc:connect' }, [page.port2]);
    await tick();
    await proxy.open();

    const received = [];
    page.port1.onmessage = (e) => received.push(e.data);
    page.port1.start();

    page.port1.postMessage(JSON.stringify({ type: 'call', id: 'sw-1', method: 'x/y', args: {} }));
    await tick();
    assert.deepStrictEqual(JSON.parse(MockWebSocket.last.sentData.at(-1)), {
      type: 'call',
      id: 'sw-1',
      method: 'x/y',
      args: {},
    });
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'callback', id: 'sw-1', result: 1 }));
    await tick();
    assert.deepStrictEqual(JSON.parse(received.at(-1)), { type: 'callback', id: 'sw-1', result: 1 });

    proxy.close();
    page.port1.close();
    conn.port1.close();
  });

  it('should take SharedWorker online/offline over the connection port', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const conn = new MessageChannel();
    globalThis.self.dispatch({ ports: [conn.port2] }, 'connect');
    const calls = [];
    const { online, offline } = WrpcClient;
    WrpcClient.online = () => calls.push('online');
    WrpcClient.offline = () => calls.push('offline');
    try {
      conn.port1.postMessage({ type: 'wrpc:online' });
      conn.port1.postMessage({ type: 'wrpc:offline' });
      await tick();
    } finally {
      WrpcClient.online = online;
      WrpcClient.offline = offline;
    }
    assert.deepStrictEqual(calls, ['online', 'offline']);
    proxy.close();
    conn.port1.close();
  });

  it('should ignore junk on a SharedWorker connection port', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const conn = new MessageChannel();
    globalThis.self.dispatch({ ports: [conn.port2] }, 'connect');
    conn.port1.postMessage(null);
    conn.port1.postMessage('hello');
    conn.port1.postMessage({ type: 42 });
    await tick();
    // Still alive: a real connect after the junk registers as usual.
    const page = new MessageChannel();
    conn.port1.postMessage({ type: 'wrpc:connect' }, [page.port2]);
    await tick();
    const received = [];
    page.port1.onmessage = (e) => received.push(e.data);
    page.port1.start();
    await proxy.open();
    MockWebSocket.last.dispatchMessage('payload');
    await tick();
    assert.deepStrictEqual(received, ['payload']);
    proxy.close();
    page.port1.close();
    conn.port1.close();
  });

  it('should let the url option override the location-derived one', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const derived = new WrpcClientProxy();
    await derived.open();
    assert.strictEqual(MockWebSocket.last.url, 'ws://localhost:8020');
    derived.close();
    const explicit = new WrpcClientProxy({ url: 'wss://api.example.com/rpc' });
    await explicit.open();
    assert.strictEqual(MockWebSocket.last.url, 'wss://api.example.com/rpc');
    explicit.close();
  });

  it('should release the port and its pending answers when a page closes its port', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch1.port2] });
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch2.port2] });
    await proxy.open();
    const received = [];
    ch1.port1.onmessage = (e) => received.push({ port: 1, data: e.data });
    ch2.port1.onmessage = (e) => received.push({ port: 2, data: e.data });
    ch1.port1.start();
    ch2.port1.start();

    // A call parked on port 1, then the page goes away. The proxy's own
    // `close` listener was registered at connect time, so it runs before
    // this one — and Node delivers `close` later than the next tick.
    ch1.port1.postMessage(JSON.stringify({ type: 'call', id: 'gone', method: 'x/y', args: {} }));
    await tick();
    const closed = new Promise((resolve) => ch1.port2.addEventListener('close', resolve, { once: true }));
    ch1.port1.close();
    await closed;

    // The call the closed page was waiting for is cancelled upstream: it
    // used to run on with nobody to hear the answer.
    assert.deepStrictEqual(JSON.parse(MockWebSocket.last.sentData.at(-1)), { type: 'cancel', id: 'gone' });
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'event', name: 'unit/name', data: 1 }));
    // Its answer, arriving anyway, is nobody's: dropped, not broadcast to
    // every other page as it used to be. An event still reaches everyone.
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'callback', id: 'gone', result: 0 }));
    await tick();
    assert.deepStrictEqual(
      received.map((r) => r.port),
      [2],
    );

    proxy.close();
    ch2.port1.close();
  });

  it("should unsubscribe a page's subscriptions on its goodbye, and forget every id on an upstream close", async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch1.port2] });
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch2.port2] });
    await proxy.open();
    const received = [];
    ch1.port1.onmessage = (e) => received.push({ port: 1, data: e.data });
    ch2.port1.onmessage = (e) => received.push({ port: 2, data: e.data });
    ch1.port1.start();
    ch2.port1.start();
    ch1.port1.postMessage(JSON.stringify({ type: 'subscribe', id: 'feed', method: 'x/ticks', args: {} }));
    ch1.port1.postMessage(JSON.stringify({ type: 'call', id: 'c1', method: 'x/y', args: {} }));
    await tick();
    // The page's transport says goodbye (`wrpc:close`) before closing its
    // port — what an engine that never fires MessagePort close still hears.
    ch1.port1.postMessage({ type: 'wrpc:close' });
    await tick();
    const sent = MockWebSocket.last.sentData.slice(-2).map((data) => JSON.parse(data));
    assert.deepStrictEqual(
      sent.sort((a, b) => a.type.localeCompare(b.type)),
      [
        { type: 'cancel', id: 'c1' },
        { type: 'unsubscribe', id: 'feed' },
      ],
    );
    // Data for the feed arriving late is nobody's.
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'data', id: 'feed', data: 1 }));
    await tick();
    assert.deepStrictEqual(received, []);
    // Page 2 subscribes; the upstream connection closes: nothing is
    // remembered for it, and its answer after the reconnect is dropped.
    ch2.port1.postMessage(JSON.stringify({ type: 'subscribe', id: 'feed2', method: 'x/ticks', args: {} }));
    await tick();
    MockWebSocket.last.close();
    await tick();
    await tick();
    MockWebSocket.last.dispatchMessage(JSON.stringify({ type: 'data', id: 'feed2', data: 1 }));
    await tick();
    assert.deepStrictEqual(
      received.filter((r) => r.port === 2 && JSON.parse(r.data).type === 'data'),
      [],
    );
    proxy.close();
    ch1.port1.close();
    ch2.port1.close();
    ch1.port2.close();
    ch2.port2.close();
  });

  it('should carry an attachments frame across the port both ways, routed by the packet it carries', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    // Revision 2 end to end: the server selected `wrpc.v2`, and each page
    // named revision 2 on its first ping (the proxy answers with its own).
    MockWebSocket.protocol = 'wrpc.v2';
    const proxy = new WrpcClientProxy();
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch1.port2] });
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch2.port2] });
    await proxy.open();
    MockWebSocket.protocol = '';
    const received = [];
    const pongs = [];
    const take = (port) => (e) =>
      typeof e.data === 'string' && e.data.includes('"pong"')
        ? pongs.push(e.data)
        : received.push({ port, data: e.data });
    ch1.port1.onmessage = take(1);
    ch2.port1.onmessage = take(2);
    ch1.port1.start();
    ch2.port1.start();
    ch1.port1.postMessage('{"type":"ping","v":2}');
    ch2.port1.postMessage('{"type":"ping","v":2}');
    await until(() => pongs.length === 2);
    assert.deepStrictEqual(pongs, ['{"type":"pong","v":2,"pace":true}', '{"type":"pong","v":2,"pace":true}']);

    // Up: the page's client sent a call with bytes as a frame; it goes on
    // the wire as it is.
    const call = { type: 'call', id: 'bin-1', method: 'files/put', args: { body: new Uint8Array([1, 2, 3]) } };
    ch1.port1.postMessage(encodeAttachments(call));
    await until(() => MockWebSocket.last.sentData?.length > 0);
    const sent = MockWebSocket.last.sentData.at(-1);
    assert.ok(sent instanceof Uint8Array, 'a frame, not JSON');
    assert.deepStrictEqual(decodeAttachments(sent), { ...call, args: { body: new Uint8Array([1, 2, 3]) } });

    // Down: the answer, a frame with bytes, reaches the caller's port only
    // (the socket hands over an ArrayBuffer, as a browser's does).
    const answer = encodeAttachments({ type: 'callback', id: 'bin-1', result: { thumb: new Uint8Array([9]) } });
    MockWebSocket.last.dispatchMessage(answer.buffer);
    await until(() => received.length === 1);
    await tick();
    assert.deepStrictEqual(
      received.map((r) => r.port),
      [1],
    );
    assert.deepStrictEqual(decodeAttachments(received[0].data).result.thumb, new Uint8Array([9]));

    // An event with bytes is for every page; a batch is broadcast as before.
    MockWebSocket.last.dispatchMessage(
      encodeAttachments({ type: 'event', name: 'files/ready', data: new Uint8Array([7]) }).buffer,
    );
    await until(() => received.length === 3);
    assert.deepStrictEqual(
      received.slice(1).map((r) => r.port),
      [1, 2],
    );

    // A stream-style frame keeps its slot until the stream ends, like text.
    ch2.port1.postMessage(JSON.stringify({ type: 'call', id: 'bin-2', method: 'x/y', args: {} }));
    await until(() => MockWebSocket.last.sentData.length === 2);
    MockWebSocket.last.dispatchMessage(
      encodeAttachments({ type: 'stream', id: 'bin-2', status: 'end', data: new Uint8Array([1]) }).buffer,
    );
    await until(() => received.length === 4);
    assert.strictEqual(received.at(-1).port, 2);

    proxy.close();
    ch1.port1.close();
    ch1.port2.close();
    ch2.port1.close();
    ch2.port2.close();
  });

  it('should treat a page that named no revision as a 1.0 page: a frame from upstream reaches it as JSON', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    MockWebSocket.protocol = 'wrpc.v2';
    const proxy = new WrpcClientProxy();
    const old = new MessageChannel();
    const modern = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [old.port2] });
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [modern.port2] });
    await proxy.open();
    MockWebSocket.protocol = '';
    const got = { old: [], modern: [] };
    old.port1.onmessage = (e) => got.old.push(e.data);
    modern.port1.onmessage = (e) => got.modern.push(e.data);
    old.port1.start();
    modern.port1.start();
    // A 1.0 page's heartbeat names nothing, and is answered as 1.0 was.
    old.port1.postMessage('{"type":"ping"}');
    modern.port1.postMessage('{"type":"ping","v":2}');
    await until(() => got.old.length === 1 && got.modern.length === 1);
    assert.deepStrictEqual([got.old[0], got.modern[0]], ['{"type":"pong"}', '{"type":"pong","v":2,"pace":true}']);

    // One event with bytes, for every page: each in the form it reads.
    MockWebSocket.last.dispatchMessage(
      encodeAttachments({ type: 'event', name: 'files/ready', data: { blob: new Uint8Array([7, 8]) } }).buffer,
    );
    await until(() => got.old.length === 2 && got.modern.length === 2);
    assert.deepStrictEqual(JSON.parse(got.old[1]), {
      type: 'event',
      name: 'files/ready',
      data: { blob: { 0: 7, 1: 8 } },
    });
    assert.deepStrictEqual(decodeAttachments(got.modern[1]).data.blob, new Uint8Array([7, 8]));

    // A routed answer follows the same rule.
    old.port1.postMessage(JSON.stringify({ type: 'call', id: 'o-1', method: 'files/get', args: {} }));
    await until(() => MockWebSocket.last.sentData?.length === 1);
    MockWebSocket.last.dispatchMessage(
      encodeAttachments({ type: 'callback', id: 'o-1', result: { blob: new Uint8Array([1]) } }).buffer,
    );
    await until(() => got.old.length === 3);
    assert.deepStrictEqual(JSON.parse(got.old[2]), { type: 'callback', id: 'o-1', result: { blob: { 0: 1 } } });
    assert.strictEqual(got.modern.length, 2, 'the answer went to its caller only');

    proxy.close();
    for (const port of [old.port1, old.port2, modern.port1, modern.port2]) port.close();
  });

  it('should send a page’s frame as the JSON of its packet when upstream of the proxy is a 1.0 server', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    MockWebSocket.protocol = 'wrpc.v1';
    const proxy = new WrpcClientProxy();
    const page = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
    await proxy.open();
    MockWebSocket.protocol = '';
    page.port1.start();
    const call = { type: 'call', id: 'up-1', method: 'files/put', args: { body: new Uint8Array([1, 2, 3]) } };
    page.port1.postMessage(encodeAttachments(call));
    await until(() => MockWebSocket.last.sentData?.length > 0);
    const sent = MockWebSocket.last.sentData.at(-1);
    assert.strictEqual(typeof sent, 'string', 'no frame reaches a server that reads none');
    assert.deepStrictEqual(JSON.parse(sent), { ...call, args: { body: { 0: 1, 1: 2, 2: 3 } } });

    proxy.close();
    page.port1.close();
    page.port2.close();
  });

  it('should answer a call it cannot forward with a coded error, never an unhandled rejection', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const unhandled = [];
    const onUnhandled = (error) => unhandled.push(error);
    process.on('unhandledRejection', onUnhandled);
    const originalConnect = WrpcClient.connect;
    WrpcClient.connect = async () => {
      throw Object.assign(new Error('upstream refused'), { code: 502 });
    };
    const proxy = new WrpcClientProxy();
    const { port1, port2 } = new MessageChannel();
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
      const received = [];
      port1.onmessage = (e) => received.push(e.data);
      port1.start();
      port1.postMessage(JSON.stringify({ type: 'call', id: 'c-1', method: 'x/y', args: {} }));
      port1.postMessage(encodeAttachments({ type: 'call', id: 'c-2', method: 'x/y', args: { b: new Uint8Array(1) } }));
      // Not packets at all: nothing to answer, nothing to blow up on.
      port1.postMessage('not json');
      port1.postMessage(new Uint8Array([1, 2, 3]));
      port1.postMessage(JSON.stringify({ type: 'event', name: 'x/y', data: 1 }));
      await until(() => received.length === 2);
      await tick();
      assert.deepStrictEqual(
        received.map((text) => JSON.parse(text)),
        [
          { type: 'callback', id: 'c-1', error: { message: 'upstream refused', code: 502 } },
          { type: 'callback', id: 'c-2', error: { message: 'upstream refused', code: 502 } },
        ],
      );
      // A heartbeat is answered without a connection at all.
      port1.postMessage(JSON.stringify({ type: 'ping' }));
      await until(() => received.length === 3);
      assert.deepStrictEqual(JSON.parse(received.at(-1)), { type: 'pong' });
    } finally {
      // Closed whatever happened above: an open port keeps the process alive.
      proxy.close();
      port1.close();
      port2.close();
      WrpcClient.connect = originalConnect;
      process.off('unhandledRejection', onUnhandled);
    }
    assert.deepStrictEqual(unhandled, []);
  });
  // The proxy rebuilds its options bag for the connection it owns: what it
  // does not hand over by name is lost there, silently.
  it('should hand the connection it owns what it was given, the marks of its socket among it', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const originalConnect = WrpcClient.connect;
    let seen = null;
    WrpcClient.connect = async (url, options) => {
      seen = { url, options };
      throw Object.assign(new Error('no upstream in this test'), { code: 503 });
    };
    const ws = { highWaterMark: 4096, lowWaterMark: 1024, maxHighWaterMark: 8192 };
    const proxy = new WrpcClientProxy({
      url: 'ws://up.test/api',
      ws,
      heartbeat: false,
      callTimeout: 1234,
      logger: false,
    });
    try {
      await assert.rejects(proxy.open(), /no upstream in this test/);
      assert.strictEqual(seen.url, 'ws://up.test/api');
      assert.deepStrictEqual(seen.options.ws, ws);
      assert.deepStrictEqual(
        [seen.options.heartbeat, seen.options.callTimeout, seen.options.logger],
        [false, 1234, false],
      );
    } finally {
      WrpcClient.connect = originalConnect;
      proxy.close();
    }
  });

  it('should give pages whose first calls arrive together one upstream, and tell them of its loss at once', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const originalConnect = WrpcClient.connect;
    let connects = 0;
    WrpcClient.connect = (...args) => {
      connects++;
      return originalConnect.apply(WrpcClient, args);
    };
    const proxy = new WrpcClientProxy({ reconnect: false });
    const pages = [new MessageChannel(), new MessageChannel(), new MessageChannel()];
    const received = pages.map(() => []);
    try {
      // A loop, not forEach: each page's handler writes into the shared list.
      for (let i = 0; i < pages.length; i++) {
        const { port1, port2 } = pages[i];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
        port1.onmessage = (event) => received[i].push(JSON.parse(event.data));
        port1.start();
      }
      // Three tabs, three first calls in one turn: three upstream sockets before.
      pages.forEach(({ port1 }, i) => {
        port1.postMessage(JSON.stringify({ type: 'call', id: `c${i}`, method: 'x/y', args: {} }));
      });
      await until(() => MockWebSocket.last?.sentData?.length === 3);
      assert.strictEqual(connects, 1, 'one connect for all three');
      // The upstream goes while the three wait: each hears it now — a call
      // used to sit until its callTimeout.
      MockWebSocket.last.close();
      await until(() => received.every((messages) => messages.length === 1));
      received.forEach((messages, i) => {
        assert.deepStrictEqual(messages[0], {
          type: 'callback',
          id: `c${i}`,
          error: { message: 'The worker lost its connection to the server', code: 503 },
        });
      });
    } finally {
      proxy.close();
      for (const { port1, port2 } of pages) {
        port1.close();
        port2.close();
      }
      WrpcClient.connect = originalConnect;
    }
  });

  // A binary stream is packets AND raw chunks: the `stream` packet announces
  // it, the chunks carry its bytes, a `stream` packet with a status ends it.
  // Both halves have to cross the worker, or a page's upload reaches the
  // server empty and a server's download reaches the page empty.
  const bytesOf = (data) => new Uint8Array(data instanceof ArrayBuffer ? data : (data.buffer ?? data));

  it('should bring a server-opened stream to the pages: its chunks follow its announcement', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const pages = [new MessageChannel(), new MessageChannel()];
    const got = pages.map(() => []);
    try {
      // A loop, not forEach: each page's handler writes into the shared list.
      for (let i = 0; i < pages.length; i++) {
        const { port1, port2 } = pages[i];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
        port1.onmessage = (event) => got[i].push(event.data);
        port1.start();
      }
      await proxy.open();
      const upstream = MockWebSocket.last;
      // The download's call, and its answer naming the stream.
      pages[0].port1.postMessage(JSON.stringify({ type: 'call', id: 'd-1', method: 'media/download', args: {} }));
      await until(() => upstream.sentData?.length === 1);
      upstream.dispatchMessage(JSON.stringify({ type: 'callback', id: 'd-1', result: { id: 's-1' } }));
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 's-1', name: 'report.csv', size: 3 }));
      upstream.dispatchMessage(chunkEncode('s-1', new Uint8Array([1, 2, 3])).buffer);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 's-1', status: 'end' }));
      // The callback to its caller; the stream — announcement, chunk, end —
      // to every page, as the announcement always went.
      await until(() => got[0].length === 4 && got[1].length === 3);
      const chunk = got[0][2];
      assert.ok(typeof chunk !== 'string', 'the chunk arrives as bytes');
      const { id, payload } = chunkDecode(bytesOf(chunk));
      assert.strictEqual(id, 's-1');
      assert.deepStrictEqual([...payload], [1, 2, 3]);
      assert.deepStrictEqual([...bytesOf(got[1][1])], [...bytesOf(chunk)]);
      assert.deepStrictEqual(JSON.parse(got[0][3]), { type: 'stream', id: 's-1', status: 'end' });
      // Ended: a late chunk of it, and one of a stream nobody announced, go nowhere.
      upstream.dispatchMessage(chunkEncode('s-1', new Uint8Array([4])).buffer);
      upstream.dispatchMessage(chunkEncode('nobody', new Uint8Array([5])).buffer);
      await tick();
      await tick();
      assert.deepStrictEqual(
        got.map((messages) => messages.length),
        [4, 3],
      );
    } finally {
      proxy.close();
      for (const { port1, port2 } of pages) {
        port1.close();
        port2.close();
      }
    }
  });

  it("should bring a page's upload to the server: its chunks go up between its packets", async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const page = new MessageChannel();
    const other = new MessageChannel();
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [other.port2] });
      page.port1.start();
      other.port1.start();
      await proxy.open();
      const upstream = MockWebSocket.last;
      page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-1', name: 'video.mp4', size: 4 }));
      page.port1.postMessage(chunkEncode('u-1', new Uint8Array([1, 2])));
      page.port1.postMessage(chunkEncode('u-1', new Uint8Array([3, 4])));
      // Another page cannot write into a stream it did not announce.
      other.port1.postMessage(chunkEncode('u-1', new Uint8Array([9])));
      page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-1', status: 'end' }));
      await until(() => upstream.sentData?.length === 4);
      await tick();
      const sent = upstream.sentData;
      assert.strictEqual(sent.length, 4, 'nothing from the other page');
      assert.deepStrictEqual(JSON.parse(sent[0]), { type: 'stream', id: 'u-1', name: 'video.mp4', size: 4 });
      assert.deepStrictEqual(
        sent.slice(1, 3).map((bytes) => {
          const { id, payload } = chunkDecode(bytesOf(bytes));
          return [id, ...payload];
        }),
        [
          ['u-1', 1, 2],
          ['u-1', 3, 4],
        ],
      );
      assert.deepStrictEqual(JSON.parse(sent[3]), { type: 'stream', id: 'u-1', status: 'end' });
      // Ended: a chunk after it is dropped, not forwarded.
      page.port1.postMessage(chunkEncode('u-1', new Uint8Array([5])));
      await tick();
      await tick();
      assert.strictEqual(upstream.sentData.length, 4);
    } finally {
      proxy.close();
      for (const port of [page.port1, page.port2, other.port1, other.port2]) port.close();
    }
  });

  // A page writes into a port, the worker into ONE socket for every page. A
  // port has no `bufferedAmount`, and the worker looked at no answer of its
  // socket: the upload of a page behind a worker sat in the worker's socket
  // whole. A page paces itself by a ping the worker answers — once it has
  // taken what the page posted, and not while its socket is full.
  describe('a page paces what it posts by the worker', () => {
    const PACE_PING = JSON.stringify({ type: 'ping', pace: true });
    // The answers to a pacing ping: they say `pace`, as the ping did.
    const pongsOf = (received) => received.filter((data) => data === '{"type":"pong","pace":true}');

    const stage = async () => {
      savedSelf = globalThis.self;
      globalThis.self = createSwEnv();
      const proxy = new WrpcClientProxy();
      const page = new MessageChannel();
      const received = [];
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
      page.port1.onmessage = (event) => received.push(event.data);
      page.port1.start();
      const close = () => {
        proxy.close();
        page.port1.close();
        page.port2.close();
      };
      return { proxy, page, received, close };
    };

    it('should answer the ping once what the page posted before it has gone up', async () => {
      const { page, received, close } = await stage();
      try {
        // Not opened yet: the chunk and the ping wait for the same connection.
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-1', name: 'big.bin', size: 2 }));
        page.port1.postMessage(chunkEncode('u-1', new Uint8Array([1, 2])));
        page.port1.postMessage(PACE_PING);
        await until(() => pongsOf(received).length === 1);
        const upstream = MockWebSocket.last;
        assert.strictEqual(upstream.sentData.length, 2, 'the page was answered before its chunk went up');
      } finally {
        close();
      }
    });

    it('should hold the answer while its socket is full, and give it when the socket drained', async () => {
      const { proxy, page, received, close } = await stage();
      try {
        await proxy.open();
        const upstream = MockWebSocket.last;
        // Two megabytes unsent: over the socket's mark, so its write says so.
        upstream.bufferedAmount = 2 * 1024 * 1024;
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-2', name: 'big.bin', size: 2 }));
        page.port1.postMessage(chunkEncode('u-2', new Uint8Array([1, 2])));
        page.port1.postMessage(PACE_PING);
        await until(() => upstream.sentData?.length === 2);
        for (let i = 0; i < 4; i++) await tick();
        assert.deepStrictEqual(pongsOf(received), [], 'a page was told to go on into a socket that is full');
        // A heartbeat is not a pacing ping: answered at once, as it always
        // was — with a pong that says no `pace`, so the page does not take it
        // for the one it is held by.
        page.port1.postMessage(JSON.stringify({ type: 'ping' }));
        await until(() => received.includes('{"type":"pong"}'));
        assert.deepStrictEqual(pongsOf(received), [], 'the answer to a heartbeat said `pace`');
        upstream.bufferedAmount = 0;
        await until(() => pongsOf(received).length === 1);
      } finally {
        close();
      }
    });

    it('should answer at once while its socket has room', async () => {
      const { proxy, page, received, close } = await stage();
      try {
        await proxy.open();
        page.port1.postMessage(PACE_PING);
        await until(() => pongsOf(received).length === 1);
      } finally {
        close();
      }
    });

    it('should answer a page whose worker cannot connect, and one that waited when the connection is lost', async () => {
      const { proxy, page, received, close } = await stage();
      const originalConnect = WrpcClient.connect;
      try {
        WrpcClient.connect = async () => {
          throw Object.assign(new Error('upstream refused'), { code: 502 });
        };
        page.port1.postMessage(PACE_PING);
        await until(() => pongsOf(received).length === 1);
        WrpcClient.connect = originalConnect;
        await proxy.open();
        const upstream = MockWebSocket.last;
        upstream.bufferedAmount = 2 * 1024 * 1024;
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-3', name: 'big.bin', size: 2 }));
        page.port1.postMessage(chunkEncode('u-3', new Uint8Array([1, 2])));
        page.port1.postMessage(PACE_PING);
        await until(() => upstream.sentData?.length === 2);
        for (let i = 0; i < 4; i++) await tick();
        assert.strictEqual(pongsOf(received).length, 1);
        upstream.close();
        await until(() => pongsOf(received).length === 2);
      } finally {
        WrpcClient.connect = originalConnect;
        close();
      }
    });

    // Both halves together: a page's client over its port, the worker, its
    // socket. writeAll() over one buffer never yields — every answer of a
    // port was "accepted" — so all of it was in the port, and then in the
    // worker's socket, before anything else could happen.
    it('should make a page’s writeAll() wait for the worker a megabyte at a time, and carry every byte up', async () => {
      savedSelf = globalThis.self;
      globalThis.self = createSwEnv();
      const proxy = new WrpcClientProxy();
      const worker = { postMessage: (data, transfer) => globalThis.self.dispatch({ data, ports: transfer ?? [] }) };
      const page = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker,
        heartbeat: false,
        reconnect: false,
      });
      try {
        await proxy.open();
        const upstream = MockWebSocket.last;
        // The worker answered the port's first ping: from here it is asked.
        await until(() => page.revision === 2);
        const size = 4 * 1024 * 1024;
        const upload = page.createStream('big.bin', size);
        let settled = false;
        const writing = upload.writeAll(new Uint8Array(size)).then((whole) => {
          settled = true;
          return whole;
        });
        await Promise.resolve();
        await Promise.resolve();
        assert.strictEqual(settled, false, 'four megabytes were posted in one go');
        assert.strictEqual(await writing, true);
        upload.end();
        const uploaded = () => {
          let bytes = 0;
          for (const data of upstream.sentData ?? []) {
            if (typeof data !== 'string') bytes += chunkDecode(bytesOf(data)).payload.length;
          }
          return bytes;
        };
        await until(() => uploaded() === size);
      } finally {
        page.close();
        proxy.close();
      }
    });

    it('should forget a page that left while it waited', async () => {
      const { proxy, page, received, close } = await stage();
      try {
        await proxy.open();
        const upstream = MockWebSocket.last;
        upstream.bufferedAmount = 2 * 1024 * 1024;
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-4', name: 'big.bin', size: 2 }));
        page.port1.postMessage(chunkEncode('u-4', new Uint8Array([1, 2])));
        page.port1.postMessage(PACE_PING);
        await until(() => upstream.sentData?.length === 2);
        page.port1.postMessage({ type: 'wrpc:close' });
        await until(() => upstream.sentData.length === 3); // its upload, terminated
        upstream.bufferedAmount = 0;
        for (let i = 0; i < 8; i++) await tick();
        assert.deepStrictEqual(pongsOf(received), []);
      } finally {
        close();
      }
    });
  });

  // A stream's limit is said by its receiver and kept by its sender, and a
  // worker stands between them: the server's word on an upload is for the
  // page that announced it, and a page's word on a server stream — which
  // every page was sent — is one of several the server is to keep to.
  describe('a stream’s limit crosses the worker', () => {
    const limitOf = (id, limit) => JSON.stringify({ type: 'stream', id, status: 'limit', limit });
    const textOf = (data) => (typeof data === 'string' ? data : null);
    const limitsSent = (upstream, id) => {
      const limits = [];
      for (const data of upstream.sentData ?? []) {
        const packet = textOf(data) === null ? null : JSON.parse(data);
        if (packet?.type === 'stream' && packet.id === id && packet.status === 'limit') limits.push(packet.limit);
      }
      return limits;
    };

    // What a page hears on its port, as packets: the text of it.
    const packetsOf = (inbox) => inbox.filter((data) => typeof data === 'string').map((data) => JSON.parse(data));

    // A wait on the loop, not on a timer: for a test whose timers are mocked.
    const settle = async (predicate, message) => {
      for (let i = 0; i < 500 && !predicate(); i++) await tick();
      assert.ok(predicate(), message);
    };

    // `count` pages on one worker, what each received in `received[i]`.
    const stage = async (count, options = {}) => {
      savedSelf = globalThis.self;
      globalThis.self = createSwEnv();
      const proxy = new WrpcClientProxy(options);
      const pages = [];
      const received = [];
      for (let i = 0; i < count; i++) {
        const page = new MessageChannel();
        const inbox = [];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
        page.port1.onmessage = (event) => inbox.push(event.data);
        page.port1.start();
        pages.push(page);
        received.push(inbox);
      }
      await proxy.open();
      const close = () => {
        proxy.close();
        for (const page of pages) {
          page.port1.close();
          page.port2.close();
        }
      };
      return { proxy, pages, received, upstream: MockWebSocket.last, close };
    };

    it('should bring the server’s limit on an upload to the page that announced it, and no other', async () => {
      const { pages, received, upstream, close } = await stage(2);
      try {
        const announced = { type: 'stream', id: 'u-9', name: 'big.bin', size: 8, cancel: true, pace: true };
        pages[0].port1.postMessage(JSON.stringify(announced));
        await until(() => upstream.sentData?.length === 1);
        upstream.dispatchMessage(limitOf('u-9', 4096));
        await until(() => received[0].length === 1);
        for (let i = 0; i < 4; i++) await tick();
        assert.deepStrictEqual(
          received[0].map((data) => JSON.parse(data)),
          [JSON.parse(limitOf('u-9', 4096))],
        );
        assert.deepStrictEqual(received[1], [], 'another page was told the limit of an upload it does not send');
        // And the upload is the page's still: the limit was taken for no
        // stream of the server's.
        pages[0].port1.postMessage(chunkEncode('u-9', new Uint8Array([1, 2])));
        await until(() => upstream.sentData.length === 2);
        // A limit for an upload nobody here sends crossed its end on the wire.
        upstream.dispatchMessage(limitOf('u-gone', 1));
        for (let i = 0; i < 4; i++) await tick();
        assert.deepStrictEqual([received[0].length, received[1].length], [1, 0]);
      } finally {
        close();
      }
    });

    it('should say upstream the least of what the pages reading a server stream said, repeats and all', async () => {
      const { pages, upstream, close } = await stage(3);
      try {
        upstream.dispatchMessage(
          JSON.stringify({ type: 'stream', id: 'd-9', name: 'big.bin', size: 1 << 20, cancel: true, pace: true }),
        );
        await tick();
        const [first, second] = pages;
        first.port1.postMessage(limitOf('d-9', 1000));
        await until(() => limitsSent(upstream, 'd-9').length === 1);
        second.port1.postMessage(limitOf('d-9', 500));
        await until(() => limitsSent(upstream, 'd-9').length === 2);
        // The slower reader holds the stream: the faster one's word still
        // goes up, as a repeat — the server hears that somebody is there.
        first.port1.postMessage(limitOf('d-9', 2000));
        await until(() => limitsSent(upstream, 'd-9').length === 3);
        second.port1.postMessage(limitOf('d-9', 3000));
        await until(() => limitsSent(upstream, 'd-9').length === 4);
        assert.deepStrictEqual(limitsSent(upstream, 'd-9'), [1000, 500, 500, 2000]);
        // What is no limit, and a word on a stream this worker does not hold.
        first.port1.postMessage(limitOf('d-9', -1));
        first.port1.postMessage(limitOf('d-9', '4000'));
        first.port1.postMessage(limitOf('d-none', 4000));
        // The slower reader leaves: the one that is left is the one to wait for.
        second.port1.postMessage({ type: 'wrpc:close' });
        await until(() => limitsSent(upstream, 'd-9').length === 5);
        assert.deepStrictEqual(limitsSent(upstream, 'd-9').at(-1), 2000);
        assert.deepStrictEqual(limitsSent(upstream, 'd-none'), []);
      } finally {
        close();
      }
    });

    it('should not take a page’s limit on a server stream for the end of its own upload of that id', async () => {
      const { pages, upstream, close } = await stage(1);
      try {
        const [page] = pages;
        upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'same', name: 'down.bin', size: 8, pace: true }));
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'same', name: 'up.bin', size: 2, cancel: true }));
        page.port1.postMessage(limitOf('same', 4));
        page.port1.postMessage(chunkEncode('same', new Uint8Array([1, 2])));
        await until(() => upstream.sentData?.length === 3);
        assert.deepStrictEqual(limitsSent(upstream, 'same'), [4]);
        const { id, payload } = chunkDecode(bytesOf(upstream.sentData[2]));
        assert.deepStrictEqual([id, ...payload], ['same', 1, 2], 'its upload was forgotten at the limit');
      } finally {
        close();
      }
    });

    // A page says its limit as it reads. Held to the limit of a page that
    // froze, the page beside it has nothing to read and says nothing either:
    // the age of the frozen page's word was asked only at a word that never
    // came, and the stream stood until its server stopped it for both.
    it('should let go of the page that holds a stream once it said nothing for half a minute, with no page speaking', async (t) => {
      const log = recorder();
      const { pages, upstream, close } = await stage(2, { heartbeat: false, logger: log.writer });
      try {
        t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
        const announced = { type: 'stream', id: 'd-6', name: 'big.bin', size: 1 << 20, pace: true };
        upstream.dispatchMessage(JSON.stringify(announced));
        await tick();
        pages[0].port1.postMessage(limitOf('d-6', 500));
        await settle(() => limitsSent(upstream, 'd-6').length === 1, 'the first limit never went up');
        pages[1].port1.postMessage(limitOf('d-6', 9000));
        await settle(() => limitsSent(upstream, 'd-6').length === 2, 'the second word never went up');
        for (let i = 0; i < 3; i++) {
          t.mock.timers.tick(10_000);
          await tick();
        }
        assert.deepStrictEqual(limitsSent(upstream, 'd-6'), [500, 500], 'thirty seconds are not half a minute past');
        t.mock.timers.tick(10_000);
        await settle(() => limitsSent(upstream, 'd-6').length === 3, 'a frozen page was waited for for good');
        // The page beside it said nothing for as long, and is the one waited for now.
        assert.deepStrictEqual(limitsSent(upstream, 'd-6'), [500, 500, 9000]);
        const line = log.find('proxy.limit.aged');
        assert.deepStrictEqual([line.level, line.id, line.limit], ['debug', 'd-6', 500]);
        for (let i = 0; i < 6; i++) {
          t.mock.timers.tick(10_000);
          await tick();
        }
        assert.deepStrictEqual(limitsSent(upstream, 'd-6'), [500, 500, 9000], 'the worker spoke for a page by itself');
        assert.strictEqual(log.all('proxy.limit.aged').length, 1);
      } finally {
        t.mock.timers.reset();
        close();
      }
    });

    it('should say nothing by itself for a stream one page reads, however long that page is quiet', async (t) => {
      const log = recorder();
      const { pages, upstream, close } = await stage(2, { heartbeat: false, logger: log.writer });
      try {
        t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
        upstream.dispatchMessage(
          JSON.stringify({ type: 'stream', id: 'd-4', name: 'big.bin', size: 1 << 20, pace: true }),
        );
        await tick();
        pages[0].port1.postMessage(limitOf('d-4', 500));
        await settle(() => limitsSent(upstream, 'd-4').length === 1, 'the limit never went up');
        for (let i = 0; i < 12; i++) {
          t.mock.timers.tick(10_000);
          await tick();
        }
        // Its server is the one to find it silent: nobody is held behind it here.
        assert.deepStrictEqual(limitsSent(upstream, 'd-4'), [500]);
        assert.strictEqual(log.find('proxy.limit.aged'), undefined);
        pages[0].port1.postMessage(limitOf('d-4', 600));
        await settle(() => limitsSent(upstream, 'd-4').length === 2, 'a page that spoke again was not heard');
      } finally {
        t.mock.timers.reset();
        close();
      }
    });

    // Sent up as it was, one page's word that its copy was over ended the
    // stream for the page that was reading it.
    it('should keep a server stream going for the pages still reading it when one fails its copy', async () => {
      const { pages, received, upstream, close } = await stage(2, { heartbeat: false });
      try {
        const announced = { type: 'stream', id: 'd-5', name: 'feed.bin', size: 1 << 20, cancel: true, pace: true };
        upstream.dispatchMessage(JSON.stringify(announced));
        await tick();
        pages[0].port1.postMessage(limitOf('d-5', 500));
        await until(() => limitsSent(upstream, 'd-5').length === 1);
        pages[1].port1.postMessage(limitOf('d-5', 9000));
        await until(() => limitsSent(upstream, 'd-5').length === 2);
        const failed = { message: 'Stream feed.bin was left unread by its reader', code: 408 };
        pages[0].port1.postMessage(JSON.stringify({ type: 'callback', id: 'd-5', error: failed }));
        // The reader that is left is the one to wait for; the server hears no more than that.
        await until(() => limitsSent(upstream, 'd-5').length === 3);
        assert.deepStrictEqual(limitsSent(upstream, 'd-5'), [500, 500, 9000]);
        const answers = upstream.sentData.filter((data) => typeof data === 'string' && data.includes('"callback"'));
        assert.deepStrictEqual(answers, [], 'a page that failed its copy ended the stream for the page reading it');
        // The page that spoke is told its stream is over, and is sent none of what follows.
        await until(() => packetsOf(received[0]).some((packet) => packet.status === 'terminate'));
        const before = received[0].length;
        upstream.dispatchMessage(chunkEncode('d-5', new Uint8Array([1, 2, 3])).buffer);
        await until(() => received[1].some((data) => typeof data !== 'string'));
        assert.strictEqual(received[0].length, before, 'a page that let go of the stream was sent more of it');
      } finally {
        close();
      }
    });

    it('should send up the word of a page that lets go of a stream nobody else is known to read', async () => {
      const { pages, upstream, close } = await stage(2, { heartbeat: false });
      try {
        const announced = { type: 'stream', id: 'd-3', name: 'feed.bin', size: 1 << 20, cancel: true, pace: true };
        upstream.dispatchMessage(JSON.stringify(announced));
        await tick();
        pages[0].port1.postMessage(limitOf('d-3', 500));
        await until(() => limitsSent(upstream, 'd-3').length === 1);
        const gone = {
          type: 'callback',
          id: 'd-3',
          error: { message: 'Stream feed.bin is no longer read', code: 499 },
        };
        pages[0].port1.postMessage(JSON.stringify(gone));
        // The other page holds a copy it never read: the stream is the server's to stop.
        await until(() => upstream.sentData.some((data) => typeof data === 'string' && data.includes('"callback"')));
        assert.deepStrictEqual(JSON.parse(upstream.sentData.at(-1)), gone);
      } finally {
        close();
      }
    });

    it('should stop waiting for a page that has said nothing for half a minute, at the next word', async (t) => {
      const { pages, upstream, close } = await stage(2);
      try {
        t.mock.timers.enable({ apis: ['Date'] });
        upstream.dispatchMessage(
          JSON.stringify({ type: 'stream', id: 'd-8', name: 'big.bin', size: 1 << 20, pace: true }),
        );
        await tick();
        pages[0].port1.postMessage(limitOf('d-8', 500));
        await until(() => limitsSent(upstream, 'd-8').length === 1);
        pages[1].port1.postMessage(limitOf('d-8', 9000));
        await until(() => limitsSent(upstream, 'd-8').length === 2);
        // A tab that died without closing its port: a reader that is alive
        // says its limit every ten seconds.
        t.mock.timers.setTime(Date.now() + 31_000);
        pages[1].port1.postMessage(limitOf('d-8', 9500));
        await until(() => limitsSent(upstream, 'd-8').length === 3);
        assert.deepStrictEqual(limitsSent(upstream, 'd-8'), [500, 500, 9500]);
      } finally {
        close();
      }
    });

    it('should say nothing for a page that held a stream and went silent, once the page beside it left', async (t) => {
      const { pages, upstream, close } = await stage(2);
      try {
        t.mock.timers.enable({ apis: ['Date'] });
        upstream.dispatchMessage(
          JSON.stringify({ type: 'stream', id: 'd-9', name: 'big.bin', size: 1 << 20, pace: true }),
        );
        await tick();
        pages[0].port1.postMessage(limitOf('d-9', 500));
        await until(() => limitsSent(upstream, 'd-9').length === 1);
        pages[1].port1.postMessage(limitOf('d-9', 9000));
        await until(() => limitsSent(upstream, 'd-9').length === 2);
        // The page whose limit holds the stream has said nothing since, and
        // the worker's own clock was not there to look (a worker that slept).
        // Now the reader beside it leaves: nobody is left whose word to say.
        t.mock.timers.setTime(Date.now() + 31_000);
        pages[1].port1.postMessage({ type: 'wrpc:close' });
        for (let i = 0; i < 4; i++) await tick();
        assert.deepStrictEqual(limitsSent(upstream, 'd-9'), [500, 500]);
        // And it comes back with its next word.
        pages[0].port1.postMessage(limitOf('d-9', 700));
        await until(() => limitsSent(upstream, 'd-9').length === 3);
        assert.deepStrictEqual(limitsSent(upstream, 'd-9'), [500, 500, 700]);
      } finally {
        close();
      }
    });

    it('should tell the writer of an upload that upstream is lost, where it listens', async () => {
      const { pages, received, upstream, close } = await stage(2);
      try {
        const listening = { type: 'stream', id: 'u-7', name: 'a.bin', size: 8, cancel: true, pace: true };
        pages[0].port1.postMessage(JSON.stringify(listening));
        // A page of 2.0.1 announces neither: it reports such an answer as a
        // callback nobody waited for.
        pages[1].port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-6', name: 'b.bin', size: 8 }));
        await until(() => upstream.sentData?.length === 2);
        upstream.close();
        await until(() => received[0].length === 1);
        for (let i = 0; i < 4; i++) await tick();
        const error = { message: 'The worker lost its connection to the server', code: 503 };
        assert.deepStrictEqual(JSON.parse(received[0][0]), { type: 'callback', id: 'u-7', error });
        assert.deepStrictEqual(received[1], []);
      } finally {
        close();
      }
    });

    // The announcement was dropped, the chunks were dropped — and upload()
    // resolved, with nothing sent and nobody told.
    it('should tell the writer of an upload its worker could not forward, and drop the rest of it', async () => {
      savedSelf = globalThis.self;
      globalThis.self = createSwEnv();
      const originalConnect = WrpcClient.connect;
      const dials = [];
      WrpcClient.connect = async (...args) => {
        dials.push(args);
        throw Object.assign(new Error('upstream refused'), { code: 502 });
      };
      const proxy = new WrpcClientProxy();
      const page = new MessageChannel();
      const received = [];
      try {
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
        page.port1.onmessage = (event) => received.push(event.data);
        page.port1.start();
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-5', name: 'a.bin', size: 2, cancel: true }));
        page.port1.postMessage(chunkEncode('u-5', new Uint8Array([1, 2])));
        page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-4', name: 'b.bin', size: 2 }));
        await until(() => received.length === 1);
        for (let i = 0; i < 4; i++) await tick();
        const error = { message: 'upstream refused', code: 502 };
        assert.deepStrictEqual(
          received.map((data) => JSON.parse(data)),
          [{ type: 'callback', id: 'u-5', error }],
        );
        assert.ok(dials.length > 0);
      } finally {
        WrpcClient.connect = originalConnect;
        proxy.close();
        page.port1.close();
        page.port2.close();
      }
    });

    // Both halves together: a page's client, the worker, its socket.
    it('should hold a page’s upload to the server’s limit, and say a page’s own limit to the server', async () => {
      savedSelf = globalThis.self;
      globalThis.self = createSwEnv();
      const proxy = new WrpcClientProxy();
      const worker = { postMessage: (data, transfer) => globalThis.self.dispatch({ data, ports: transfer ?? [] }) };
      const page = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker,
        heartbeat: false,
        reconnect: false,
      });
      try {
        await proxy.open();
        const upstream = MockWebSocket.last;
        await until(() => page.pacing);
        const upload = page.createStream('big.bin', 1 << 20);
        await until(() => upstream.sentData?.length === 1);
        assert.strictEqual(JSON.parse(upstream.sentData[0]).pace, true, 'a page behind a worker that carries limits');
        upstream.dispatchMessage(limitOf(upload.id, 4096));
        const drained = new Promise((resolve) => upload.once('drain', resolve));
        await until(() => upload.write(new Uint8Array(1024)) === false);
        upstream.dispatchMessage(limitOf(upload.id, 1 << 20));
        await drained;
        assert.strictEqual(upload.write(new Uint8Array(1024)), true);

        const announced = { type: 'stream', id: 'd-7', name: 'down.bin', size: 1 << 24, cancel: true, pace: true };
        upstream.dispatchMessage(JSON.stringify(announced));
        await until(() => {
          try {
            return page.getStream('d-7') !== null;
          } catch {
            return false;
          }
        });
        void page.getStream('d-7').read();
        // Half of the page's 64 MiB for its one stream, two megabytes at most.
        await until(() => limitsSent(upstream, 'd-7').length === 1);
        assert.deepStrictEqual(limitsSent(upstream, 'd-7'), [2 * 1024 * 1024]);
      } finally {
        page.close();
        proxy.close();
      }
    });
  });

  it('should terminate the stream upstream of a page that leaves mid-upload', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const page = new MessageChannel();
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
      page.port1.start();
      await proxy.open();
      const upstream = MockWebSocket.last;
      page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-2', name: 'big.bin', size: 1024 }));
      page.port1.postMessage(chunkEncode('u-2', new Uint8Array([1])));
      await until(() => upstream.sentData?.length === 2);
      // The server would otherwise wait for the rest of the bytes forever.
      page.port1.postMessage({ type: 'wrpc:close' });
      await until(() => upstream.sentData.length === 3);
      assert.deepStrictEqual(JSON.parse(upstream.sentData[2]), { type: 'stream', id: 'u-2', status: 'terminate' });
    } finally {
      proxy.close();
      page.port1.close();
      page.port2.close();
    }
  });

  // The receiver's word on a stream — a `callback` error on the stream's
  // id — crosses the worker both ways: down to the page that announced the
  // upload, up from the page that let go of a download.
  it("should bring the server's word on an upload to the page that announced it, and no other", async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const page = new MessageChannel();
    const other = new MessageChannel();
    const got = { page: [], other: [] };
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [other.port2] });
      page.port1.onmessage = (e) => got.page.push(e.data);
      other.port1.onmessage = (e) => got.other.push(e.data);
      page.port1.start();
      other.port1.start();
      await proxy.open();
      const upstream = MockWebSocket.last;
      page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-3', name: 'big.bin', size: 1024, cancel: true }));
      page.port1.postMessage(chunkEncode('u-3', new Uint8Array([1])));
      await until(() => upstream.sentData?.length === 2);
      // The announcement went up as the page wrote it, the flag included.
      assert.strictEqual(JSON.parse(upstream.sentData[0]).cancel, true);
      const refusal = {
        type: 'callback',
        id: 'u-3',
        error: { message: 'Stream big.bin is no longer read', code: 499 },
      };
      upstream.dispatchMessage(JSON.stringify(refusal));
      await until(() => got.page.length === 1);
      assert.deepStrictEqual(JSON.parse(got.page[0]), refusal);
      // What the page's writable answers with: the terminate goes up, and
      // the upload is over — a chunk behind it is dropped.
      page.port1.postMessage(JSON.stringify({ type: 'stream', id: 'u-3', status: 'terminate' }));
      await until(() => upstream.sentData.length === 3);
      assert.deepStrictEqual(JSON.parse(upstream.sentData[2]), { type: 'stream', id: 'u-3', status: 'terminate' });
      page.port1.postMessage(chunkEncode('u-3', new Uint8Array([2])));
      await tick();
      await tick();
      assert.strictEqual(upstream.sentData.length, 3);
      assert.deepStrictEqual(got.other, [], 'another page heard of an upload that was not its own');
    } finally {
      proxy.close();
      for (const port of [page.port1, page.port2, other.port1, other.port2]) port.close();
    }
  });

  it("should say upstream that a page let go of a server stream, and bring the stream's terminate to every page", async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const pages = [new MessageChannel(), new MessageChannel()];
    const got = pages.map(() => []);
    try {
      // A loop, not forEach: each page's handler writes into the shared list.
      for (let i = 0; i < pages.length; i++) {
        const { port1, port2 } = pages[i];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
        port1.onmessage = (event) => got[i].push(event.data);
        port1.start();
      }
      await proxy.open();
      const upstream = MockWebSocket.last;
      upstream.dispatchMessage(
        JSON.stringify({ type: 'stream', id: 's-3', name: 'live.bin', size: 1024, cancel: true }),
      );
      await until(() => got.every((messages) => messages.length === 1));
      // Every page was handed the announcement as the server wrote it.
      for (const messages of got) assert.strictEqual(JSON.parse(messages[0]).cancel, true);
      const cancel = {
        type: 'callback',
        id: 's-3',
        error: { message: 'Stream live.bin is no longer read', code: 499 },
      };
      pages[0].port1.postMessage(JSON.stringify(cancel));
      await until(() => upstream.sentData?.length === 1);
      assert.deepStrictEqual(JSON.parse(upstream.sentData[0]), cancel);
      // The server's answer is the stream's terminate — for every page that
      // holds the stream, not for the one that spoke: its callback took no
      // slot for the id.
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 's-3', status: 'terminate' }));
      await until(() => got.every((messages) => messages.length === 2));
      for (const messages of got) {
        assert.deepStrictEqual(JSON.parse(messages[1]), { type: 'stream', id: 's-3', status: 'terminate' });
      }
    } finally {
      proxy.close();
      for (const { port1, port2 } of pages) {
        port1.close();
        port2.close();
      }
    }
  });

  // A server stream goes to the pages that were there when it was announced,
  // and the worker knows which of them are left. It forwarded every chunk to
  // nobody, for as long as the server liked to send, once its pages had gone.
  it('should cancel upstream, once, from the worker, a server stream nobody is left to read', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const pages = [new MessageChannel(), new MessageChannel()];
    const got = pages.map(() => []);
    try {
      // A loop, not forEach: each page's handler writes into the shared list.
      for (let i = 0; i < pages.length; i++) {
        const { port1, port2 } = pages[i];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
        port1.onmessage = (event) => got[i].push(event.data);
        port1.start();
      }
      await proxy.open();
      const upstream = MockWebSocket.last;
      const sentUp = () => (upstream.sentData ?? []).filter((data) => typeof data === 'string').map(JSON.parse);
      upstream.dispatchMessage(
        JSON.stringify({ type: 'stream', id: 'd-1', name: 'big.bin', size: 1024, cancel: true }),
      );
      upstream.dispatchMessage(chunkEncode('d-1', new Uint8Array([1])).buffer);
      await until(() => got.every((messages) => messages.length === 2));
      // One page leaves: the other still holds the stream.
      pages[0].port1.postMessage({ type: 'wrpc:close' });
      await tick();
      await tick();
      assert.deepStrictEqual(sentUp(), [], 'a download one page still held was cancelled');
      upstream.dispatchMessage(chunkEncode('d-1', new Uint8Array([2])).buffer);
      await until(() => got[1].length === 3);
      assert.strictEqual(got[0].length, 2, 'a page that left was sent more of the stream');
      // The last one leaves: the server is told, as a page tells it.
      pages[1].port1.postMessage({ type: 'wrpc:close' });
      await until(() => sentUp().length === 1);
      assert.deepStrictEqual(sentUp()[0], {
        type: 'callback',
        id: 'd-1',
        error: { message: 'Stream is no longer read', code: 499 },
      });
      // What is still on its way goes nowhere, and is not answered again.
      upstream.dispatchMessage(chunkEncode('d-1', new Uint8Array([3])).buffer);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-1', status: 'terminate' }));
      await tick();
      await tick();
      assert.strictEqual(sentUp().length, 1);
      assert.strictEqual(got[1].length, 3);
    } finally {
      proxy.close();
      for (const { port1, port2 } of pages) {
        port1.close();
        port2.close();
      }
    }
  });

  it('should cancel at once a server stream announced to no page, and say nothing to a sender that did not ask', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    try {
      await proxy.open();
      const upstream = MockWebSocket.last;
      const sentUp = () => (upstream.sentData ?? []).filter((data) => typeof data === 'string').map(JSON.parse);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-2', name: 'a.bin', size: 8, cancel: true }));
      await until(() => sentUp().length === 1);
      assert.deepStrictEqual(sentUp()[0].error, { message: 'Stream is no longer read', code: 499 });
      assert.strictEqual(sentUp()[0].id, 'd-2');
      // 2.0.1 and 1.0 announce without `cancel`: they would log an answer nobody waited for.
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-3', name: 'b.bin', size: 8 }));
      await tick();
      await tick();
      assert.strictEqual(sentUp().length, 1);
    } finally {
      proxy.close();
    }
  });

  it("should send a page's events and its batched calls upstream, and each answer of a batch to its own page", async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    for (const { port2 } of [ch1, ch2]) globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
    const received = [];
    ch1.port1.onmessage = (e) => received.push({ port: 1, data: e.data });
    ch2.port1.onmessage = (e) => received.push({ port: 2, data: e.data });
    ch1.port1.start();
    ch2.port1.start();
    await proxy.open();
    const upstream = MockWebSocket.last;
    upstream.sentData = [];
    // An event has no id, by protocol; a batch is an array. Both stopped at
    // the proxy's id check: the event never reached the server, and every
    // call of the batch waited out its callTimeout.
    const event = JSON.stringify({ type: 'event', name: 'chat/typing', data: { on: true } });
    const batch = JSON.stringify([
      { type: 'call', id: 'b1', method: 'x/y', args: {} },
      { type: 'call', id: 'b2', method: 'x/y', args: {} },
    ]);
    ch1.port1.postMessage(event);
    ch1.port1.postMessage(batch);
    ch2.port1.postMessage(JSON.stringify({ type: 'call', id: 'other', method: 'x/y', args: {} }));
    await until(() => upstream.sentData.length === 3);
    assert.deepStrictEqual(upstream.sentData.slice(0, 2), [event, batch], 'forwarded as the page wrote them');
    // The answers, alone or in one frame (a request/response uplink sends the
    // batch's back as an array): each to the page that asked.
    upstream.dispatchMessage(JSON.stringify({ type: 'callback', id: 'b1', result: 1 }));
    upstream.dispatchMessage(
      JSON.stringify([
        { type: 'callback', id: 'b2', result: 2 },
        { type: 'callback', id: 'other', result: 3 },
      ]),
    );
    await until(() => received.length === 3);
    await tick();
    assert.deepStrictEqual(received.map((r) => [r.port, JSON.parse(r.data).id]).sort(), [
      [1, 'b1'],
      [1, 'b2'],
      [2, 'other'],
    ]);
    proxy.close();
    for (const { port1, port2 } of [ch1, ch2]) {
      port1.close();
      port2.close();
    }
  });

  it('should answer each call of a batch it cannot forward', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    proxy.open = async () => {
      throw Object.assign(new Error('offline'), { code: 503 });
    };
    const ch = new MessageChannel();
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch.port2] });
    const received = [];
    ch.port1.onmessage = (e) => received.push(JSON.parse(e.data));
    ch.port1.start();
    ch.port1.postMessage(
      JSON.stringify([
        { type: 'call', id: 'b1', method: 'x/y', args: {} },
        { type: 'call', id: 'b2', method: 'x/y', args: {} },
      ]),
    );
    await until(() => received.length === 2);
    assert.deepStrictEqual(
      received.map((packet) => [packet.id, packet.error.code]),
      [
        ['b1', 503],
        ['b2', 503],
      ],
    );
    proxy.close();
    ch.port1.close();
    ch.port2.close();
  });

  it('should answer a subscribe it cannot forward with its end, and an unsubscribe with nothing', async (t) => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    proxy.open = async () => {
      throw Object.assign(new Error('offline'), { code: 503 });
    };
    const ch = new MessageChannel();
    // Closed whatever happens below: an open port keeps the process alive.
    t.after(() => {
      proxy.close();
      ch.port1.close();
      ch.port2.close();
    });
    globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [ch.port2] });
    const received = [];
    ch.port1.onmessage = (e) => received.push(JSON.parse(e.data));
    ch.port1.start();
    ch.port1.postMessage(JSON.stringify({ type: 'unsubscribe', id: 'f0' }));
    ch.port1.postMessage(JSON.stringify({ type: 'subscribe', id: 'f1', method: 'x/feed', args: {} }));
    await until(() => received.length > 0);
    await tick();
    assert.deepStrictEqual(received, [{ type: 'end', id: 'f1', error: { message: 'offline', code: 503 } }]);
  });

  it('should send none of a stream to a page that connects after it was announced', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const early = new MessageChannel();
    const late = new MessageChannel();
    const got = { early: [], late: [] };
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [early.port2] });
      early.port1.onmessage = (e) => got.early.push(e.data);
      early.port1.start();
      await proxy.open();
      const upstream = MockWebSocket.last;
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-4', name: 'c.bin', size: 2, cancel: true }));
      await until(() => got.early.length === 1);
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [late.port2] });
      late.port1.onmessage = (e) => got.late.push(e.data);
      late.port1.start();
      upstream.dispatchMessage(chunkEncode('d-4', new Uint8Array([1, 2])).buffer);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-4', status: 'end' }));
      await until(() => got.early.length === 3);
      await tick();
      // It never heard of the stream: a chunk and an end of it were two errors there.
      assert.deepStrictEqual(got.late, []);
    } finally {
      proxy.close();
      for (const port of [early.port1, early.port2, late.port1, late.port2]) port.close();
    }
  });

  // Behind a worker every page is sent a server stream, and only the page
  // that asked reads it. The copy on another page is that page's to drop —
  // swept, or past its cap — and its drop is nobody else's business: said to
  // the server, it ended the stream for the page that was reading it.
  it('should not end the stream for the page reading it when another page drops a copy it never read', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    // A ServiceWorker as a page sees it: postMessage reaches the worker's `self`.
    const worker = { postMessage: (data, transfer = []) => globalThis.self.dispatch({ data, ports: transfer }) };
    const connect = (options) =>
      WrpcClient.connect('ws://unused', {
        transport: ClientEventTransport,
        worker,
        heartbeat: false,
        reconnect: false,
        ...options,
      });
    const reader = await connect({});
    const bystander = await connect({ streamIdleTimeout: 20 });
    const escalated = [];
    bystander.on('error', (error) => escalated.push(error));
    try {
      await proxy.open();
      const upstream = MockWebSocket.last;
      const sentUp = () => (upstream.sentData ?? []).filter((data) => typeof data === 'string').map(JSON.parse);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-5', name: 'd.bin', size: 6, cancel: true }));
      upstream.dispatchMessage(chunkEncode('d-5', new Uint8Array([1, 2])).buffer);
      const held = (client) => {
        try {
          return client.getStream('d-5');
        } catch {
          return null;
        }
      };
      await until(() => held(reader) !== null && held(bystander) !== null);
      const readable = held(reader);
      const copy = held(bystander);
      assert.deepStrictEqual(Array.from(await readable.read()), [1, 2]);
      // The bystander's copy is swept: failed, on that page alone.
      const swept = Date.now() + 2000;
      while (copy.error === null && Date.now() < swept) await new Promise((resolve) => setTimeout(resolve, 10));
      assert.strictEqual(copy.error.code, 408);
      await tick();
      assert.deepStrictEqual(sentUp(), [], 'a page that never read the stream spoke for the one reading it');
      // And the stream goes on for its reader.
      upstream.dispatchMessage(chunkEncode('d-5', new Uint8Array([3, 4, 5, 6])).buffer);
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 'd-5', status: 'end' }));
      assert.deepStrictEqual(Array.from(await readable.read()), [3, 4, 5, 6]);
      assert.strictEqual(await readable.read(), null);
      assert.deepStrictEqual([readable.status, readable.error], ['closed', null]);
      assert.deepStrictEqual(escalated, []);
    } finally {
      reader.close();
      bystander.close();
      proxy.close();
    }
  });

  // Every stream the server announces and does not end is an entry in the
  // worker, and a message to every page: two hundred thousand of them were
  // 48 MiB there. The worker holds as many as a page does, and no more.
  it('should cap the server streams the worker holds open, and refuse the rest upstream', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy();
    const page = new MessageChannel();
    const got = [];
    try {
      globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [page.port2] });
      page.port1.onmessage = (e) => got.push(JSON.parse(e.data));
      page.port1.start();
      await proxy.open();
      const upstream = MockWebSocket.last;
      const sentUp = () => (upstream.sentData ?? []).filter((data) => typeof data === 'string').map(JSON.parse);
      const announce = (id, cancel = true) =>
        upstream.dispatchMessage(
          JSON.stringify({ type: 'stream', id, name: 'x', size: 8, ...(cancel ? { cancel } : {}) }),
        );
      for (let i = 0; i < 300; i++) announce(`s${i}`);
      await until(() => got.length === 256);
      await tick();
      await tick();
      assert.strictEqual(got.length, 256, 'a page was handed every stream a server cared to announce');
      // The 44 past the cap: their sender asked to hear, and was told.
      assert.strictEqual(sentUp().length, 44);
      assert.deepStrictEqual(sentUp()[0], {
        type: 'callback',
        id: 's256',
        error: { message: 'Too many open streams', code: 429 },
      });
      // One that did not ask hears nothing — and is still not handed over.
      announce('quiet', false);
      await tick();
      await tick();
      assert.deepStrictEqual([got.length, sentUp().length], [256, 44]);
      // A stream that ends gives its place back.
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 's0', status: 'end' }));
      announce('next');
      await until(() => got.length === 258);
      assert.deepStrictEqual(got.at(-1).id, 'next');
    } finally {
      proxy.close();
      page.port1.close();
      page.port2.close();
    }
  });

  it('should end the server streams the pages were reading when upstream is lost', async () => {
    savedSelf = globalThis.self;
    globalThis.self = createSwEnv();
    const proxy = new WrpcClientProxy({ reconnect: false });
    const pages = [new MessageChannel(), new MessageChannel()];
    const got = pages.map(() => []);
    try {
      // A loop, not forEach: each page's handler writes into the shared list.
      for (let i = 0; i < pages.length; i++) {
        const { port1, port2 } = pages[i];
        globalThis.self.dispatch({ data: { type: 'wrpc:connect' }, ports: [port2] });
        port1.onmessage = (event) => got[i].push(event.data);
        port1.start();
      }
      await proxy.open();
      const upstream = MockWebSocket.last;
      upstream.dispatchMessage(JSON.stringify({ type: 'stream', id: 's-9', name: 'live.bin', size: 1024 }));
      upstream.dispatchMessage(chunkEncode('s-9', new Uint8Array([1])).buffer);
      await until(() => got.every((messages) => messages.length === 2));
      // No `end` will come: each reader hears the stream is over now.
      upstream.close();
      await until(() => got.every((messages) => messages.length === 3));
      for (const messages of got) {
        assert.deepStrictEqual(JSON.parse(messages[2]), { type: 'stream', id: 's-9', status: 'terminate' });
      }
    } finally {
      proxy.close();
      for (const { port1, port2 } of pages) {
        port1.close();
        port2.close();
      }
    }
  });
});
