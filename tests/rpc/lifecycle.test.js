'use strict';

const { describe } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');
const { randomUUID } = require('node:crypto');

const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { Schema } = require('@alexify/metaschema');

const { defineRouter } = require('../../index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
const { WrpcPeer } = require('../../src/webrtc/index.js');
const { attachConsumers } = require('../../src/broker/index.js');
const {
  createWorkers,
  serveWorker,
  ClientWorkerTransport,
  ClientEventTransport,
  WrpcClientProxy,
} = require('../../src/worker/index.js');
const { createRouterHost } = require('../../src/worker/router.js');
const { createAuthGate } = require('../../src/auth/gate.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { workerScope, openPage } = require('../helpers/worker.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { createFakeRtc } = require('../webrtc/fake-rtc.js');
const { FakeSignalHub } = require('../webrtc/fake-signal-hub.js');
const { runLifecycleContract, outcomeOf, overClient } = require('./lifecycle-contract.js');
const { runHostileHooksContract } = require('./hostile-hooks-contract.js');
const { runRightsContract } = require('./rights-contract.js');

const JSON_TYPE = { 'content-type': 'application/json' };
const argsOf = (body) => ({ params: {}, query: {}, body });
const answered = (packet) => (packet.error ? { code: packet.error.code } : { value: packet.result });

// A call as text, its args as they are handed in: what is not JSON too.
const callText = (name, args, id = randomUUID()) =>
  `{"type":"call","id":"${id}","method":"life/${name}","args":${args}}`;
const BROKEN = '{"params":{},"query":{},"body":{"n":}}';

// One message out on a socket of its own, and the answer to it.
const exchange = async (t, url, text) => {
  const socket = new WebSocket(url, ['wrpc.v2']);
  t.after(() => socket.close());
  await new Promise((resolve) => socket.addEventListener('open', resolve, { once: true }));
  const answer = new Promise((resolve) => socket.addEventListener('message', ({ data }) => resolve(JSON.parse(data))));
  socket.send(text);
  return answered(await answer);
};

const posted = async (url, body, init = {}) => {
  const res = await fetch(url, { method: 'POST', headers: JSON_TYPE, body, ...init });
  return { status: res.status, body: await res.json() };
};

// A server behind a group of one, this very thread: the options hold hooks,
// which no thread could be sent, and everything passes as from another.
const overThreads = async (t, options, mode) => {
  const { server } = await bootServer(t, options);
  const workers = createWorkers({ life: serveWorker({ rpc: server.rpc }) }, { logger: false });
  t.after(() => workers.close());
  await workers.start();
  return connectClient(t, 'worker://life', { transport: ClientWorkerTransport, workers, mode });
};

const carriers = {
  'a WebSocket': {
    async open(t, options) {
      const { url } = await bootServer(t, options);
      const client = await connectClient(t, url);
      return { ...overClient(client), broken: (name) => exchange(t, url, callText(name, BROKEN)) };
    },
  },
  'one packet a POST': {
    bytes: false,
    async open(t, options) {
      const { origin } = await bootServer(t, options);
      const url = `${origin}/api`;
      const call = async (name, args, init) => answered((await posted(url, callText(name, args), init)).body);
      return {
        call: (name, body) => call(name, JSON.stringify(argsOf(body))),
        broken: (name) => call(name, BROKEN),
        cancel: (name) => {
          const controller = new AbortController();
          const settled = outcomeOf(call(name, JSON.stringify(argsOf({})), { signal: controller.signal }));
          return { settled, cancel: () => controller.abort() };
        },
      };
    },
  },
  'a batch in one POST': {
    bytes: false,
    async open(t, options) {
      const { origin } = await bootServer(t, options);
      const call = async (name, args) => {
        const text = `[${callText('quiet', '{}')},${callText(name, args)}]`;
        const { body } = await posted(`${origin}/api`, text);
        assert.equal(body[0].result, 'quiet', 'the rest of the batch is answered');
        return answered(body[1]);
      };
      return { call: (name, body) => call(name, JSON.stringify(argsOf(body))), broken: (name) => call(name, BROKEN) };
    },
  },
  'an endpoint': {
    bytes: false,
    via: 'rest',
    part: 'body',
    async open(t, options) {
      const { origin } = await bootServer(t, options);
      const call = async (name, text, init) => {
        const { status, body } = await posted(`${origin}/api/life/${name}`, text, init);
        return status === 200 ? { value: body } : { code: status };
      };
      return {
        call: (name, body) => call(name, JSON.stringify(body)),
        broken: (name) => call(name, '{"n":'),
        cancel: (name) => {
          const controller = new AbortController();
          const settled = outcomeOf(call(name, '{}', { signal: controller.signal }));
          return { settled, cancel: () => controller.abort() };
        },
      };
    },
  },
  'an event stream': {
    bytes: false,
    async open(t, options) {
      const { origin } = await bootServer(t, options);
      return overClient(await connectClient(t, `${origin}/api`, { transport: ClientSseTransport }));
    },
  },
  "a worker's port": {
    async open(t, options) {
      const { server } = await bootServer(t, options);
      const worker = {
        postMessage(message, transfer) {
          if (message?.type === 'wrpc:connect') server.rpc.attachPort(transfer[0]);
        },
      };
      return overClient(await connectClient(t, 'local:bridge', { transport: ClientEventTransport, worker }));
    },
  },
  // Behind a worker's proxy, in the worker: there is no server at all.
  "a worker's own router": {
    // A method it does not have is the server's.
    unknown: false,
    async open(t, { router, hooks, observerTimeout, auth }) {
      const worker = workerScope(t);
      const options = { hooks, observerTimeout, logger: false };
      if (auth) options.auth = createAuthGate(auth, { level: 'host' });
      const client = () => Promise.reject(new Error('nothing here is for a server'));
      const proxy = new WrpcClientProxy({ client, router: createRouterHost(router, options) });
      t.after(() => proxy.close());
      return overClient((await openPage(t, worker)).client);
    },
  },
  'another thread, a session': {
    async open(t, options) {
      return overClient(await overThreads(t, options, 'session'));
    },
  },
  'another thread, a request at a time': {
    async open(t, options) {
      const { call, broken } = overClient(await overThreads(t, options, 'stateless'));
      return { call, broken };
    },
  },
  // Every handler in a group of threads, the rest of the call where it was. A
  // group of one, this very thread: the contract's handlers are closures.
  'a WebSocket, its handlers in a worker': {
    async open(t, options) {
      const { router } = options;
      for (const name of Object.keys(router.introspect().life)) {
        router.getProcedure('life', '*', name).worker = { group: 'life' };
      }
      const workers = createWorkers({ life: serveWorker({ router, logger: false }) }, { logger: false });
      t.after(() => workers.close());
      const { url } = await bootServer(t, { ...options, workers });
      await workers.start();
      const client = await connectClient(t, url);
      return { ...overClient(client), broken: (name) => exchange(t, url, callText(name, BROKEN)) };
    },
  },
  WebTransport: {
    async open(t, options) {
      const { server, url } = await bootServer(t, options);
      const world = createFakeWt();
      const acceptor = acceptSessions(server, world.sessions);
      t.after(() => acceptor.stop());
      const wt = { WebTransport: world.WebTransport };
      return overClient(await connectClient(t, url, { transport: ClientWtTransport, wt }));
    },
  },
  'a WebRTC peer': {
    async open(t, { router, hooks, observerTimeout, auth }) {
      const fake = createFakeRtc();
      const hub = new FakeSignalHub();
      t.after(() => fake.world.close());
      const peer = (id, options) => {
        const instance = new WrpcPeer({
          ...options,
          signaler: hub.signaler(id),
          rtc: fake.adapter,
          logger: false,
          client: { heartbeat: false, reconnect: false },
        });
        t.after(() => instance.close());
        return instance;
      };
      const caller = peer('a', { router: defineRouter({}) });
      const host = { hooks, observerTimeout, trust: 'none' };
      if (auth) host.auth = createAuthGate(auth, { level: 'host' });
      const callee = peer('b', { router, host });
      const link = await caller.connect('b');
      await callee.link('a').ready();
      return overClient(link.remote ?? link);
    },
  },
};

const EchoIn = new Schema('EchoIn', { body: { n: 'number' } });
const EchoOut = new Schema('EchoOut', { n: 'number' });
for (const form of ['text', 'binary']) {
  const codec = () => protoarrayCodec({ forms: [form], protoarray, binary });
  carriers[`a typed payload, the ${form} form`] = {
    format: 'typed',
    schemas: { input: EchoIn, output: EchoOut },
    async open(t, options) {
      const typed = { codec: codec(), introspection: { snapshots: true } };
      const router = options.router.merge(defineRouter({}, { codec: { payloads: true } }));
      const { url } = await bootServer(t, { ...options, ...typed, router });
      const client = await connectClient(t, url, { codec: codec() });
      await client.load('life');
      await waitFor(() => client.codec?.payloads?.size > 0, 'no payload was ever agreed');
      await timers.setTimeout(10);
      const typedArgs = (body) => (typeof body.n === 'undefined' ? argsOf(body) : { body });
      return { ...overClient(client), call: (name, body) => outcomeOf(client.call(`life/${name}`, typedArgs(body))) };
    },
  };
  carriers[`the ${form} form of a codec, untyped`] = {
    async open(t, options) {
      const { url } = await bootServer(t, { ...options, codec: codec() });
      return overClient(await connectClient(t, url, { codec: codec() }));
    },
  };
}

// One queue a procedure, driven by hand: what a delivery settles as is all
// its producer could ever learn. `retry: false`: acknowledged, or dead.
carriers['a broker'] = {
  part: 'body',
  unknown: false,
  answers: false,
  async open(t, options) {
    const { server } = await bootServer(t, options);
    const handlers = new Map();
    const idle = async () => {};
    const queue = {
      produce: idle,
      consume: async (name, handler) => {
        handlers.set(name, handler);
        return { stop: idle, pause: idle, resume: idle, healthy: true };
      },
    };
    const table = {};
    for (const name of Object.keys(options.router.introspect().life)) {
      const identity = { trust: name === 'guarded' ? 'token' : 'none' };
      table[name] = { target: `life/${name}`, retry: false, identity };
      if (options.auth) table[name].identity = { trust: 'service', session: { id: 'ada' } };
    }
    const consumers = await attachConsumers(server, { queue }, table, options.auth ? { auth: true } : {});
    t.after(() => consumers.stop());
    const deliver = async (name, body) => {
      let outcome = null;
      const settledAs = (made) => async (reason) => void (outcome = made(reason));
      await handlers.get(name)({
        id: randomUUID(),
        body,
        headers: {},
        attempt: 1,
        ack: settledAs(() => ({ value: undefined })),
        deadLetter: settledAs((reason) => ({ code: Number(reason.slice(0, 3)) })),
      });
      return outcome;
    };
    return {
      call: (name, body) => deliver(name, JSON.stringify(argsOf(body))),
      broken: (name) => deliver(name, BROKEN),
    };
  },
};

describe('the lifecycle of a call', () => {
  for (const [name, carrier] of Object.entries(carriers)) {
    describe(`over ${name}`, () => {
      runLifecycleContract(carrier);
      runHostileHooksContract(carrier);
      runRightsContract(carrier);
    });
  }
});
