'use strict';

// The `transport` option of connect(): a class, a list of classes, or
// nothing — then the url's scheme picks. Until 5.0 it was a name, looked up
// in a registry the subpaths wrote themselves into, so what is refused here
// says which class and which import takes its place.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const {
  connect,
  WrpcClient,
  ClientWsTransport,
  ClientHttpTransport,
  defineRouter,
  procedure,
} = require('../../index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { ClientWtTransport } = require('../../src/webtransport/index.js');
const { ClientEventTransport } = require('../../src/worker/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');

const router = () =>
  defineRouter({
    echo: {
      over: procedure({ access: 'public', handler: async (context) => context.client.transportKind }),
    },
  });

const refused = (url, options, message) =>
  assert.rejects(connect(url, options), (error) => {
    assert.strictEqual(error.code, 'ALX_ERR_CONFIG');
    assert.match(error.message, message);
    return true;
  });

const NAMES = {
  ws: /ClientWsTransport \('@alexify\/wrpc'\)/,
  http: /ClientHttpTransport \('@alexify\/wrpc'\)/,
  sse: /ClientSseTransport \('@alexify\/wrpc\/sse'\)/,
  wt: /ClientWtTransport \('@alexify\/wrpc\/wt'\)/,
  event: /ClientEventTransport \('@alexify\/wrpc\/worker'\)/,
  webrtc: /ClientRtcTransport \('@alexify\/wrpc\/webrtc'\)/,
  broker: /ClientBrokerTransport \('@alexify\/wrpc\/broker'\)/,
  worker: /ClientWorkerTransport \('@alexify\/wrpc\/worker'\)/,
};

describe('the transport option', () => {
  for (const [name, instead] of Object.entries(NAMES)) {
    it(`should refuse the name '${name}' with the class that takes its place`, async () => {
      await refused('ws://127.0.0.1:1', { transport: name }, instead);
      await refused('ws://127.0.0.1:1', { transport: [ClientHttpTransport, name] }, instead);
    });
  }

  it('should name the subpath a class is really exported from', () => {
    for (const [name, instead] of Object.entries(NAMES)) {
      const [, exported, subpath] = /^\/(\w+) \\\('@alexify\\\/wrpc(?:\\\/(\w+))?'\\\)\/$/.exec(String(instead));
      const entry = require(subpath === undefined ? '@alexify/wrpc' : `@alexify/wrpc/${subpath}`);
      assert.strictEqual(entry[exported]?.kind, name, `${exported} of ${subpath ?? 'the main entry'}`);
    }
  });

  it('should refuse a name nobody ever had, and what is no class at all', async () => {
    for (const transport of ['nope', 'toString', '__proto__']) {
      await refused('ws://127.0.0.1:1', { transport }, /is a class since 5\.0, not '\w+': see @alexify\/wrpc/);
    }
    for (const transport of [7, {}, [undefined]]) {
      await refused('ws://127.0.0.1:1', { transport }, /ClientTransport contract/);
    }
    await refused('ws://127.0.0.1:1', { transport: [] }, /must not be empty/);
  });

  it("should let a url's scheme pick between ws and http where none is given", async (t) => {
    const { url, origin } = await bootServer(t, { router: router() });
    for (const transport of [undefined, null]) {
      const socket = await connectClient(t, url, { transport });
      await socket.load('echo');
      assert.strictEqual(await socket.api.echo.over(), 'ws');
      const requests = await connectClient(t, `${origin}/api`.replace('http:', 'HTTP:'), { transport });
      await requests.load('echo');
      assert.strictEqual(await requests.api.echo.over(), 'http');
    }
  });

  // A relative url is a WebSocket's to resolve against the page: Node has no
  // page, so there the socket is the one to refuse it.
  it('should hand a url without a scheme to the WebSocket', async () => {
    await assert.rejects(connect('/api', { reconnect: false }), (error) => error.name === 'SyntaxError');
  });

  // The socket used to answer for these: "expected a ws: or wss: url".
  it('should refuse a scheme no built-in transport reads with the class that does', async () => {
    await refused('broker://billing', {}, NAMES.broker);
    await refused('worker://cpu', {}, NAMES.worker);
    await refused('webrtc:peer-1', {}, NAMES.webrtc);
    await refused('WEBRTC:peer-1', {}, NAMES.webrtc);
    await refused('ftp://host', {}, /A ftp: url needs options\.transport: a transport class/);
  });

  // It used to connect over plain requests, the options read by nobody.
  it('should refuse `wt` options no transport of the list would read', async (t) => {
    const wt = { serverCertificateHashes: [] };
    await refused('https://127.0.0.1:1', { wt }, NAMES.wt);
    await refused('https://127.0.0.1:1', { wt, transport: [ClientSseTransport, ClientHttpTransport] }, NAMES.wt);
    const { url } = await bootServer(t, { router: router() });
    const client = await connectClient(t, url, { wt, transport: [ClientWtTransport, ClientWsTransport] });
    await client.load('echo');
    assert.strictEqual(await client.api.echo.over(), 'ws', 'no WebTransport in Node: the next of the list');
  });

  it('should take a worker with its transport only, and its transport with a worker only', async () => {
    const worker = { postMessage() {} };
    const together = /options\.worker and transport: ClientEventTransport \('@alexify\/wrpc\/worker'\) go together/;
    await refused('ws://page.test', { worker }, together);
    await refused('ws://page.test', { worker, transport: ClientWsTransport }, together);
    await refused('ws://page.test', { worker, transport: [ClientEventTransport, ClientWsTransport] }, together);
    await refused('ws://page.test', { transport: ClientEventTransport }, together);
    const client = await connect('ws://page.test', { worker, transport: ClientEventTransport, heartbeat: false });
    assert.strictEqual(client.active, true);
    client.close();
  });

  // The url is a label there: its scheme used to pick the advice, and for a
  // `worker:` one that was the transport to a thread, which a page has not got.
  it('should name the transport of a worker whatever the url says', async () => {
    const worker = { postMessage() {} };
    const urls = ['worker://shared', 'local:idb', 'broker://billing', 'webrtc:peer-1', 'ftp://host', '/api'];
    for (const url of urls) {
      for (const transport of [undefined, null]) await refused(url, { worker, transport }, NAMES.event);
    }
    const client = await connect('worker://shared', { worker, transport: ClientEventTransport, heartbeat: false });
    assert.strictEqual(client.active, true, 'the advice, taken');
    client.close();
  });

  it('should name it for every name of before 5.0 as well', async () => {
    const worker = { postMessage() {} };
    for (const transport of [...Object.keys(NAMES), 'nope']) {
      await refused('worker://shared', { worker, transport }, NAMES.event);
      await refused('ws://page.test', { worker, transport }, NAMES.event);
    }
  });

  it('should take the class of an application, with a name of its own or without', async (t) => {
    const { url } = await bootServer(t, { router: router() });
    class Metered extends ClientWsTransport {
      static kind = 'metered';
      open(options) {
        // connect() maps the scheme for a `ws` transport alone.
        this.url = this.url.replace(/^http/, 'ws');
        return super.open(options);
      }
    }
    class Dead {
      open() {
        return Promise.reject(new Error('unreachable'));
      }
      close() {}
      terminate() {}
      write() {}
      on() {}
      off() {}
    }
    const entries = [];
    const logger = { level: 'info', info: (entry) => entries.push(entry), warn: (entry) => entries.push(entry) };
    const client = await connectClient(t, url, { transport: [Dead, Metered], logger });
    await client.load('echo');
    assert.strictEqual(await client.api.echo.over(), 'ws', 'what the server calls it is its own');
    const { from, to } = entries.find(({ event }) => event === 'transport.fallback');
    assert.deepStrictEqual([from, to], ['custom', 'metered']);
  });

  it('should have no registry left', () => {
    assert.strictEqual(WrpcClient.transport, undefined);
  });
});
