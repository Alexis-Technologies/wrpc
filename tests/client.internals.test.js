'use strict';

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Emitter } = require('../src/utils.js');
const { WrpcClient, WrpcError } = require('../src/client.js');
const { chunkEncode } = require('../src/chunks.js');

class FakeTransport extends Emitter {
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

  send(obj) {
    this.write(JSON.stringify(obj));
  }

  online() {}
  offline() {}
}

const makeClient = () => {
  const transport = new FakeTransport('fake://x');
  const client = new WrpcClient('fake://x', transport);
  return { client, transport };
};

describe('WrpcClient packet handling', () => {
  it('should reject a duplicate stream id in #handleStream', async () => {
    const { client, transport } = makeClient();
    const id = 'dup-1';
    transport.emit('message', JSON.stringify({ type: 'stream', id, name: 'a', size: 3 }));
    await timers.setImmediate();
    const errorPromise = new Promise((resolve) => client.once('error', resolve));
    transport.emit('message', JSON.stringify({ type: 'stream', id, name: 'a', size: 3 }));
    const error = await errorPromise;
    assert.match(error.message, /already initialized/);
  });

  it('should error in #handleStream on a status update for an unknown stream', async () => {
    const { client, transport } = makeClient();
    const errorPromise = new Promise((resolve) => client.once('error', resolve));
    transport.emit('message', JSON.stringify({ type: 'stream', id: 'missing', status: 'end' }));
    const error = await errorPromise;
    assert.match(error.message, /is not initialized/);
  });

  it('should error in #handleBinary for a chunk addressed to an unknown stream (ArrayBuffer input)', async () => {
    const { client, transport } = makeClient();
    const chunk = chunkEncode('missing', new Uint8Array([1, 2, 3]));
    const arrayBuffer = chunk.buffer.slice(chunk.byteOffset, chunk.byteOffset + chunk.byteLength);
    const errorPromise = new Promise((resolve) => client.once('error', resolve));
    transport.emit('message', arrayBuffer);
    const error = await errorPromise;
    assert.match(error.message, /is not initialized/);
  });

  it('should reject invalid JSON and structurally invalid packets in #handlePacket', async () => {
    const { client, transport } = makeClient();
    const invalidJson = new Promise((resolve) => client.once('error', resolve));
    transport.emit('message', 'not json');
    assert.match((await invalidJson).message, /Invalid JSON packet/);

    const noId = new Promise((resolve) => client.once('error', resolve));
    transport.emit('message', JSON.stringify({ type: 'callback' }));
    assert.match((await noId).message, /Packet structure error/);
  });

  it('should resolve pending calls via introspection in #handlePacket', async () => {
    const { client, transport } = makeClient();
    transport.active = true;
    const loadPromise = client.load('greeting');
    await timers.setImmediate();
    const sentPacket = JSON.parse(transport.sent[0]);
    assert.strictEqual(sentPacket.method, 'system/introspect');
    transport.emit(
      'message',
      JSON.stringify({ type: 'callback', id: sentPacket.id, result: { greeting: { hello: {} } } }),
    );
    await loadPromise;
    assert.strictEqual(typeof client.api.greeting.hello, 'function');
  });

  it('should reject pending calls with a WrpcError in #handlePacket', async () => {
    const { client, transport } = makeClient();
    transport.active = true;
    const loadPromise = client.load('greeting');
    await timers.setImmediate();
    const sentPacket = JSON.parse(transport.sent[0]);
    transport.emit(
      'message',
      JSON.stringify({ type: 'callback', id: sentPacket.id, error: { message: 'nope', code: 500 } }),
    );
    await assert.rejects(loadPromise, (error) => error instanceof WrpcError && error.code === 500);
  });

  it('should carry wire error details onto the WrpcError in #handlePacket', async () => {
    const { client, transport } = makeClient();
    transport.active = true;
    const loadPromise = client.load('greeting');
    await timers.setImmediate();
    const sentPacket = JSON.parse(transport.sent[0]);
    const details = { issues: [{ message: 'name required', path: ['name'] }] };
    transport.emit(
      'message',
      JSON.stringify({ type: 'callback', id: sentPacket.id, error: { message: 'invalid', code: 400, details } }),
    );
    await assert.rejects(loadPromise, (error) => {
      assert.ok(error instanceof WrpcError);
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details, details);
      return true;
    });
  });

  it('should leave WrpcError details absent when the wire carried none', () => {
    const error = new WrpcError({ message: 'nope', code: 404 });
    assert.strictEqual('details' in error, false);
  });
});

describe('WrpcClient static online/offline/initialize', () => {
  it('should notify tracked transports on online()/offline()', async () => {
    const { client, transport } = makeClient();
    await client.open();
    let onlineCalls = 0;
    let offlineCalls = 0;
    transport.online = () => onlineCalls++;
    transport.offline = () => offlineCalls++;

    WrpcClient.online();
    assert.strictEqual(onlineCalls, 1);
    assert.strictEqual(WrpcClient.isOnline, true);

    WrpcClient.offline();
    assert.strictEqual(offlineCalls, 1);
    assert.strictEqual(WrpcClient.isOnline, false);

    client.close();
  });

  it('should reopen inactive connections on online() and surface open() failures', async () => {
    const { client, transport } = makeClient();
    await client.open();
    transport.active = false;
    let reopenAttempted = false;
    client.open = async () => {
      reopenAttempted = true;
      throw new Error('reconnect failed');
    };
    const errorPromise = new Promise((resolve) => client.once('error', resolve));
    WrpcClient.online();
    const error = await errorPromise;
    assert.strictEqual(reopenAttempted, true);
    assert.match(error.message, /reconnect failed/);
    WrpcClient.connections.delete(client);
  });

  it('should wire window online/offline listeners in initialize() when window exists', () => {
    const listeners = {};
    globalThis.window = { addEventListener: (type, fn) => (listeners[type] = fn) };
    try {
      WrpcClient.initialize();
      assert.strictEqual(listeners.online, WrpcClient.online);
      assert.strictEqual(listeners.offline, WrpcClient.offline);
    } finally {
      delete globalThis.window;
    }
  });

  it('should wire self online/offline listeners in initialize() when only self exists', () => {
    const listeners = {};
    globalThis.self = { addEventListener: (type, fn) => (listeners[type] = fn) };
    try {
      WrpcClient.initialize();
      assert.strictEqual(listeners.online, WrpcClient.online);
      assert.strictEqual(listeners.offline, WrpcClient.offline);
    } finally {
      delete globalThis.self;
    }
  });
});

describe('WrpcClient.connect with a Service Worker (event transport)', () => {
  it('should still return a shared singleton from getInstance (deprecated)', () => {
    const first = WrpcClient.transport.event.getInstance('worker://app');
    const second = WrpcClient.transport.event.getInstance('worker://other');
    assert.strictEqual(first, second);
  });

  it('should require a worker to open a fresh instance', async () => {
    const EventTransport = WrpcClient.transport.event;
    const transport = new EventTransport('worker://fresh');
    await assert.rejects(transport.open({}), /Worker not provided/);
  });

  it('should open its own transport on connect(), forward online/offline, and close cleanly', async () => {
    const sent = [];
    const worker = { postMessage: (msg) => sent.push(msg) };

    const client = await WrpcClient.connect('worker://shared', { worker });
    assert.strictEqual(client.active, true);
    assert.ok(sent.some((m) => m.type === 'wrpc:connect'));
    assert.strictEqual(WrpcClient.transport.event.getInstance('worker://shared').active, false, 'not the singleton');

    WrpcClient.offline();
    WrpcClient.online();
    assert.ok(sent.some((m) => m.type === 'wrpc:online'));
    assert.ok(sent.some((m) => m.type === 'wrpc:offline'));

    client.close();
    assert.strictEqual(client.active, false);
  });

  // A fake worker answering every call on the port it was handed with its
  // own label — which worker answered is the whole assertion.
  const fakeWorker = (label) => {
    const worker = { connects: [], control: [] };
    worker.postMessage = (message, transfer) => {
      worker.control.push(message.type);
      if (message.type !== 'wrpc:connect') return;
      const port = transfer[0];
      worker.connects.push(port);
      port.addEventListener('message', ({ data }) => {
        // The control goodbye (`{ type: 'wrpc:close' }`) is an object; packets are strings.
        if (typeof data !== 'string') return;
        const packet = JSON.parse(data);
        if (packet.type !== 'call') return;
        port.postMessage(
          JSON.stringify({ type: 'callback', id: packet.id, result: `${label}:${worker.connects.indexOf(port)}` }),
        );
      });
      port.start();
    };
    worker.closeAll = () => {
      for (const port of worker.connects) port.close();
    };
    return worker;
  };

  it('should give each connect() its own channel with one page and two workers', async (t) => {
    const workerA = fakeWorker('A');
    const workerB = fakeWorker('B');
    const a = await WrpcClient.connect('local:a', { worker: workerA });
    const b = await WrpcClient.connect('local:b', { worker: workerB });
    t.after(() => {
      a.close();
      b.close();
      workerA.closeAll();
      workerB.closeAll();
    });

    assert.strictEqual(workerA.connects.length, 1, 'workerA saw its own wrpc:connect');
    assert.strictEqual(workerB.connects.length, 1, 'workerB was reached, not skipped');
    assert.strictEqual(await a.call('unit/method'), 'A:0');
    assert.strictEqual(await b.call('unit/method'), 'B:0');

    // Online/offline reach every worker once per client, not one worker twice.
    WrpcClient.offline();
    WrpcClient.online();
    assert.deepStrictEqual(workerA.control, ['wrpc:connect', 'wrpc:offline', 'wrpc:online']);
    assert.deepStrictEqual(workerB.control, ['wrpc:connect', 'wrpc:offline', 'wrpc:online']);

    // Independent lifecycles: closing one leaves the other connected.
    a.close();
    assert.strictEqual(a.active, false);
    assert.strictEqual(b.active, true);
    assert.strictEqual(await b.call('unit/method'), 'B:0');
  });

  it('should open two channels for two clients of one worker, and close() per client', async (t) => {
    const worker = fakeWorker('W');
    const first = await WrpcClient.connect('local:w', { worker });
    const second = await WrpcClient.connect('local:w', { worker });
    t.after(() => {
      first.close();
      second.close();
      worker.closeAll();
    });

    assert.strictEqual(worker.connects.length, 2);
    assert.notStrictEqual(worker.connects[0], worker.connects[1]);
    assert.strictEqual(await first.call('unit/method'), 'W:0');
    assert.strictEqual(await second.call('unit/method'), 'W:1');

    first.close();
    assert.strictEqual(second.active, true);
    assert.strictEqual(await second.call('unit/method'), 'W:1');
  });

  it('should reach a SharedWorker through its port', async () => {
    const sent = [];
    const worker = { port: { postMessage: (msg) => sent.push(msg) } };
    const EventTransport = WrpcClient.transport.event;
    const transport = new EventTransport('worker://shared-worker');
    await transport.open({ worker, headers: { a: '1' } });
    assert.strictEqual(sent.length, 1);
    assert.deepStrictEqual(sent[0], { type: 'wrpc:connect', headers: { a: '1' } });
    transport.online();
    transport.offline();
    assert.deepStrictEqual(
      sent.slice(1).map((m) => m.type),
      ['wrpc:online', 'wrpc:offline'],
    );
    transport.close();
    // A reopen addresses the resolved port, not the SharedWorker object.
    await transport.open({});
    assert.strictEqual(sent.at(-1).type, 'wrpc:connect');
    transport.close();
  });

  it('should make close() idempotent and safe before open()', async () => {
    const EventTransport = WrpcClient.transport.event;
    const transport = new EventTransport('worker://idle');
    assert.doesNotThrow(() => transport.close());
    await transport.open({ worker: { postMessage() {} } });
    transport.close();
    assert.doesNotThrow(() => transport.close());
    assert.doesNotThrow(() => transport.terminate());
    assert.strictEqual(transport.active, false);
  });
});

// ---------------------------------------------------------------------------
// Static introspection: use()

describe('use(): static introspection without wire traffic', () => {
  const artifact = () => ({
    greeting: { hello: { access: 'public' } },
    feed: { ticks: { access: 'public', kind: 'subscription' } },
  });

  it('should scaffold synchronously, before open(), with zero wire traffic', () => {
    const { client, transport } = makeClient();
    const result = client.use(artifact());
    assert.strictEqual(result, client, 'use() returns this');
    assert.strictEqual(typeof client.api.greeting.hello, 'function');
    assert.strictEqual(typeof client.api.feed.ticks.subscribe, 'function', 'a kind: subscription scaffolds one');
    assert.strictEqual(transport.sent.length, 0, 'nothing went over the wire');
  });

  it('should make a use() unit a real Emitter: server events land on it', async () => {
    const { client, transport } = makeClient();
    client.use(artifact());
    const seen = [];
    client.api.greeting.on('waved', (data) => void seen.push(data));
    transport.emit('message', JSON.stringify({ type: 'event', name: 'greeting/waved', data: { at: 1 } }));
    await timers.setImmediate();
    assert.deepStrictEqual(seen, [{ at: 1 }]);
  });

  it('should flip the unit to dynamic on load() after use(): it reloads on reconnect', async (t) => {
    const transport = new FakeTransport('fake://x');
    const client = new WrpcClient('fake://x', transport, {
      heartbeat: false,
      reconnect: { minDelay: 1, maxDelay: 2, retries: 2 },
    });
    t.after(() => void client.close());
    await client.open();
    client.use(artifact());
    const loadPromise = client.load('greeting');
    await timers.setImmediate();
    const sent = JSON.parse(transport.sent.at(-1));
    assert.strictEqual(sent.method, 'system/introspect');
    transport.emit('message', JSON.stringify({ type: 'callback', id: sent.id, result: { greeting: { wave: {} } } }));
    await loadPromise;
    assert.strictEqual(typeof client.api.greeting.wave, 'function');
    assert.strictEqual(client.api.greeting.hello, undefined, 'the stale static method is gone');
    // Reconnect re-introspects the load()ed unit only — 'feed' stays static.
    transport.sent.length = 0;
    transport.close();
    for (let i = 0; i < 200 && transport.sent.length === 0; i++) await timers.setTimeout(5);
    const packet = JSON.parse(transport.sent[0]);
    assert.strictEqual(packet.method, 'system/introspect');
    assert.deepStrictEqual(packet.args, ['greeting'], 'the static unit is not re-introspected');
    transport.emit('message', JSON.stringify({ type: 'callback', id: packet.id, result: { greeting: { wave: {} } } }));
  });

  it('should do nothing on use() after load() for that unit (dynamic wins)', async () => {
    const { client, transport } = makeClient();
    transport.active = true;
    const loadPromise = client.load('greeting');
    await timers.setImmediate();
    const sent = JSON.parse(transport.sent[0]);
    transport.emit('message', JSON.stringify({ type: 'callback', id: sent.id, result: { greeting: { wave: {} } } }));
    await loadPromise;
    client.use(artifact());
    assert.strictEqual(client.api.greeting.hello, undefined, 'the artifact did not overwrite the loaded unit');
    assert.strictEqual(typeof client.api.greeting.wave, 'function');
    assert.strictEqual(typeof client.api.feed.ticks.subscribe, 'function', 'other units still scaffold');
  });

  it('should throw a TypeError on bad shapes', () => {
    const { client } = makeClient();
    assert.throws(() => client.use(null), TypeError);
    assert.throws(() => client.use([]), TypeError);
    assert.throws(() => client.use('nope'), TypeError);
    assert.throws(() => client.use({ unit: 'nope' }), /unit 'unit' must be an object/);
    assert.throws(() => client.use({ unit: [] }), TypeError);
  });
});

// The client is the transport a WrpcWritable holds, so the transport's
// flow-control signal has to pass through it — both the write() boolean
// and the 'drain' that releases the producer. An HTTP transport reports
// nothing (undefined counts as accepted); a WebSocket, an RTCDataChannel and
// a worker's port do.
describe('WrpcClient backpressure passthrough', () => {
  class ThrottledTransport extends FakeTransport {
    accept = true;
    write(data) {
      super.write(data);
      return this.accept;
    }
  }

  it('should return the transport signal from write() and park createStream on drain', async (t) => {
    const transport = new ThrottledTransport('fake://x');
    const client = new WrpcClient('fake://x', transport);
    await client.open();
    t.after(() => client.close());

    assert.strictEqual(client.write('{"type":"ping"}'), true);
    transport.accept = false;
    assert.strictEqual(client.write('{"type":"ping"}'), false);

    const stream = client.createStream('upload.bin', 6);
    assert.strictEqual(stream.write(new Uint8Array([1, 2, 3])), false);
    let drained = 0;
    stream.on('drain', () => drained++);
    transport.accept = true;
    transport.emit('drain');
    await timers.setImmediate();
    assert.strictEqual(drained, 1);
    assert.strictEqual(stream.write(new Uint8Array([4, 5, 6])), true);
  });

  it('should count a transport that reports nothing as accepted', async (t) => {
    const { client, transport } = makeClient();
    await client.open();
    t.after(() => client.close());
    assert.strictEqual(client.write('{"type":"ping"}'), undefined);
    const before = transport.sent.length;
    const stream = client.createStream('upload.bin', 1);
    assert.strictEqual(stream.write(new Uint8Array([1])), true);
    assert.strictEqual(transport.sent.length - before, 2); // stream packet + chunk
  });
});

describe('createBlobUploader', () => {
  it('should be paced by the transport, answer a 503 on a close mid-way, and terminate on a failing source', async (t) => {
    // A transport that answers false to every chunk: the uploader must wait
    // for the stream's 'drain' between chunks — it used to write the whole
    // blob whatever the answer.
    class Slow extends FakeTransport {
      chunks = 0;
      write(data) {
        this.sent.push(data);
        if (typeof data === 'string') return true;
        this.chunks++;
        return false;
      }
    }
    const transport = new Slow('fake://x');
    const client = new WrpcClient('fake://x', transport);
    await transport.open();
    // Three chunks from the source, whatever a Blob's own chunking would be.
    const blob = {
      name: 'paced',
      size: 3 * 65536,
      stream: () =>
        (async function* () {
          for (let i = 0; i < 3; i++) yield new Uint8Array(65536).fill(i);
        })(),
    };
    const uploader = client.createBlobUploader(blob);
    const done = uploader.upload();
    let settled = false;
    done.then(
      () => (settled = true),
      () => (settled = true),
    );
    await timers.setTimeout(10);
    assert.strictEqual(transport.chunks, 1, 'one chunk, then a wait for drain');
    // The writable listens for the TRANSPORT's drain after a false.
    transport.emit('drain');
    await timers.setTimeout(10);
    assert.strictEqual(transport.chunks, 2, 'the next chunk after the drain');
    assert.strictEqual(settled, false);
    // The connection closes with a chunk still to go: the upload rejects
    // 503 like a call would, instead of resolving.
    transport.close();
    await assert.rejects(done, (error) => error instanceof WrpcError && error.code === 503);
    const last = JSON.parse(transport.sent.findLast((data) => typeof data === 'string'));
    assert.notStrictEqual(last.status, 'end', 'no end packet for a stream that did not finish');

    // A source that fails: the stream is terminated on the server, and the
    // failure is the caller's.
    const fresh = new FakeTransport('fake://y');
    const other = new WrpcClient('fake://y', fresh);
    await fresh.open();
    const failing = {
      name: 'broken',
      size: 10,
      stream: () =>
        (async function* () {
          yield new Uint8Array(5);
          throw new Error('disk');
        })(),
    };
    const broken = other.createBlobUploader(failing);
    await assert.rejects(broken.upload(), /disk/);
    const packets = fresh.sent.filter((data) => typeof data === 'string').map((data) => JSON.parse(data));
    assert.deepStrictEqual(packets.at(-1), { type: 'stream', id: broken.id, status: 'terminate' });
    t.diagnostic('uploader paced and failed as designed');
  });

  it('should run upload() once — a second call rejects at once instead of hanging', async () => {
    const transport = new FakeTransport('fake://once');
    const client = new WrpcClient('fake://once', transport);
    await transport.open();
    const blob = {
      name: 'once',
      size: 4,
      stream: () =>
        (async function* () {
          yield new Uint8Array(4).fill(1);
        })(),
    };
    const uploader = client.createBlobUploader(blob);
    await uploader.upload();
    // It used to write into the ended stream and wait for a drain forever.
    const again = await Promise.race([
      uploader.upload().then(
        () => 'resolved',
        (error) => error,
      ),
      timers.setTimeout(500, 'pending'),
    ]);
    assert.ok(again instanceof Error, `rejected, not ${again}`);
    assert.match(again.message, /runs once/);
    const ends = transport.sent.filter((data) => typeof data === 'string' && JSON.parse(data).status === 'end');
    assert.strictEqual(ends.length, 1, 'one end packet');
  });
});

describe('units whose procedure names collide with object members', () => {
  // --- A procedure named like an Emitter member ---------------------------------

  it('should still deliver the events of a unit whose procedures are named like Emitter members', async (t) => {
    const { Server, defineRouter, procedure, WrpcClient: Client } = require('../index.js');
    const router = defineRouter({
      chat: {
        send: procedure({
          access: 'public',
          handler: async (context) => {
            context.client.sendEvent('chat/message', { text: 'hi' });
            return 'sent';
          },
        }),
        // Honest names for procedures — and members of the unit's Emitter.
        listenerCount: procedure({ access: 'public', handler: async () => 7 }),
        emit: procedure({ access: 'public', handler: async () => 'the procedure' }),
        clear: procedure({ access: 'public', handler: async () => 'cleared on the server' }),
      },
    });
    const server = new Server({ host: '127.0.0.1', port: 0, protocol: 'http', logger: false, router });
    await server.listen();
    t.after(() => server.close());
    const { port } = server.address();
    const client = await Client.connect(`ws://127.0.0.1:${port}${server.rpc.basePath}`, {
      heartbeat: false,
      reconnect: false,
      logger: false,
    });
    t.after(() => void client.close());
    const unhandled = [];
    client.on('unhandled-event', (event) => unhandled.push(event.name));
    await client.load('chat');
    const heard = [];
    client.api.chat.on('message', (data) => heard.push(data));
    assert.strictEqual(await client.api.chat.send({}), 'sent');
    await new Promise((resolve) => setTimeout(resolve, 50));
    // With `listenerCount` the event was unhandled; with `emit` the client
    // called the server's procedure for every event that arrived.
    assert.deepStrictEqual(heard, [{ text: 'hi' }]);
    assert.deepStrictEqual(unhandled, []);
    // And the procedures are still the procedures.
    assert.strictEqual(await client.api.chat.emit({}), 'the procedure');
    assert.strictEqual(await client.api.chat.listenerCount({}), 7);
    assert.strictEqual(await client.api.chat.clear({}), 'cleared on the server');
  });

  it('should not replace the prototype of a unit through a use() method named __proto__', () => {
    const { Emitter: PublicEmitter } = require('../index.js');
    const { client } = makeClient();
    client.use(JSON.parse('{"evil":{"__proto__":{"signature":{}},"ping":{"signature":{}}}}'));
    assert.ok(client.api.evil instanceof PublicEmitter, 'still an Emitter');
    assert.strictEqual(typeof client.api.evil.ping, 'function');
  });
});
