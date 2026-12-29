'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient, ClientTransport, isClientTransport } = require('../../src/client.js');
const { defineRouter, procedure, ClientWsTransport, ClientHttpTransport } = require('../../index.js');
const { ClientEventTransport } = require('../../src/client/transports.js');
const { ClientWtTransport } = require('../../src/client/webtransport.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { ClientRtcTransport } = require('../../src/webrtc/index.js');
const { ClientBrokerTransport } = require('../../src/broker/index.js');
const { ClientWorkerTransport } = require('../../src/worker/index.js');
const { runTransportContract } = require('./transport-contract.js');
const { bootServer, connectClient } = require('../helpers/server.js');

const echoRouter = () =>
  defineRouter({
    echo: { ping: procedure({ access: 'public', handler: async () => 'pong' }) },
  });

// Every transport wrpc brings, by the name it says of itself.
const TRANSPORTS = {
  ws: ClientWsTransport,
  http: ClientHttpTransport,
  sse: ClientSseTransport,
  wt: ClientWtTransport,
  webrtc: ClientRtcTransport,
  broker: ClientBrokerTransport,
  worker: ClientWorkerTransport,
  event: ClientEventTransport,
};

describe('client transports', () => {
  for (const [name, Transport] of Object.entries(TRANSPORTS)) {
    runTransportContract(name, Transport);

    it(`should have ${Transport.name} say it is called '${name}'`, () => {
      assert.strictEqual(Transport.kind, name);
    });
  }

  it('should refuse a class that is no transport, alone and in a list, before anything opens', async () => {
    class Broken {} // no open/close/write
    assert.strictEqual(isClientTransport(Broken), false);
    for (const transport of [Broken, [Broken, ClientWsTransport], [ClientWsTransport, Broken]]) {
      await assert.rejects(
        WrpcClient.connect('x://host', { transport }),
        (error) => error instanceof TypeError && /ClientTransport contract/.test(error.message),
      );
    }
    // The bare base class does NOT qualify: open/write are exactly what a
    // subclass exists to provide, and a class that forgot them must fail
    // here, not on the first connect.
    assert.strictEqual(isClientTransport(ClientTransport), false);
  });

  // A transport given explicitly gets the url as written and the whole
  // connect() options bag in open(): that is how a peer-to-peer transport
  // receives its link (the same way the event transport receives `worker`),
  // and 'webrtc:<peer>' is a scheme mapScheme leaves alone.
  it('should hand a transport of an application the raw url and the options bag on open()', async (t) => {
    const seen = { urls: [], options: [] };
    class Recording extends ClientTransport {
      constructor(url) {
        super(url);
        seen.urls.push(url);
      }
      async open(options) {
        seen.options.push(options);
        this.active = true;
        this.emit('open');
      }
      close() {
        this.active = false;
        this.emit('close');
      }
      write() {}
    }
    const link = { token: 'link' };
    const client = await WrpcClient.connect('webrtc:peer-42', { transport: Recording, link, heartbeat: false });
    t.after(() => client.close());
    assert.deepStrictEqual(seen.urls, ['webrtc:peer-42']);
    assert.strictEqual(seen.options[0].link, link);
    assert.strictEqual(seen.options[0].transport, Recording);
  });

  // The http/sse transports must call an injected `fetch`, never the global
  // one — the seam that lets a Node app hand in undici's fetch bound to a
  // tuned Agent/Pool (keep-alive, proxying, a caching interceptor) for
  // server-to-server wrpc traffic without wrpc depending on undici itself.
  for (const transport of [ClientHttpTransport, ClientSseTransport]) {
    it(`should have the ${transport.kind} transport call an injected fetch, not the global one`, async (t) => {
      const { origin } = await bootServer(t, { router: echoRouter() });
      const globalFetch = globalThis.fetch;
      globalThis.fetch = async () => {
        throw new Error('must not reach the global fetch');
      };
      t.after(() => void (globalThis.fetch = globalFetch));
      let calls = 0;
      const injected = (...args) => {
        calls++;
        return globalFetch(...args);
      };
      const client = await connectClient(t, `${origin}/api`, { transport, fetch: injected });
      await client.load('echo');
      assert.strictEqual(await client.api.echo.ping(), 'pong');
      assert.ok(calls > 0, 'the injected fetch was never called');
    });
  }
  // Both the socket's 'error' and 'close' route to one handler, which emitted
  // what the socket gave it: an Event, never an Error, so a listener read no
  // message and a log line no stack.
  it('should emit an Error that carries the socket event when a ws open fails', async () => {
    const net = require('node:net');
    const port = await new Promise((resolve) => {
      const probe = net.createServer().listen(0, '127.0.0.1', () => {
        const { port: free } = probe.address();
        probe.close(() => resolve(free));
      });
    });
    const transport = new ClientWsTransport(`ws://127.0.0.1:${port}/api`);
    const emitted = [];
    transport.on('error', (error) => void emitted.push(error));
    await assert.rejects(transport.open(), (error) => error instanceof Error && error.cause !== undefined);
    assert.strictEqual(emitted.length, 1);
    assert.ok(emitted[0] instanceof Error, 'the error listener got an Error');
    assert.strictEqual(typeof emitted[0].cause?.type, 'string', 'with the socket event as its cause');
  });
});
