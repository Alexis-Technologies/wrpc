'use strict';

// Which worker a page dials. A page handed its client the worker once, and
// the client dialled that object for as long as it lived: at connect, and
// again at every reconnect. A ServiceWorker is replaced under a page that
// stays — a new version installs, takes over, and the old one is `redundant`
// for good. The client went on posting its connect to the object it held: a
// port cannot fail to open, so each attempt "connected", missed its
// heartbeat forty seconds later and dialled the same dead worker again.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient } = require('../../src/client.js');
const { waitFor, keepAlive } = require('../helpers/wait.js');
const { ClientEventTransport } = require('../../src/worker/index.js');

const noop = () => {};

// A worker's proxy as a page sees it, while it lives: the first pong of a
// port, the answer to its heartbeat, and every call answered with the
// worker's own label — which worker answered is the assertion. With a
// `state` it is a ServiceWorker: it has listeners, and `become()` is the
// browser moving it on.
const fakeWorker = (label, state) => {
  const worker = { label, dialled: [], control: [], alive: true };
  worker.postMessage = (message, transfer = []) => {
    worker.control.push(message.type);
    if (message.type !== 'wrpc:connect') return;
    const far = transfer[0];
    worker.dialled.push(far);
    far.onmessage = ({ data }) => {
      if (!worker.alive || typeof data !== 'string') return;
      const packet = JSON.parse(data);
      if (packet.type === 'ping') {
        far.postMessage(packet.v === undefined ? '{"type":"pong"}' : '{"type":"pong","v":2,"pace":true}');
      } else if (packet.type === 'call') {
        far.postMessage(JSON.stringify({ type: 'callback', id: packet.id, result: label }));
      }
    };
    far.start();
  };
  if (state !== undefined) {
    const listeners = new Set();
    worker.state = state;
    worker.listeners = listeners;
    worker.addEventListener = (type, listener) => void (type === 'statechange' && listeners.add(listener));
    worker.removeEventListener = (type, listener) => void (type === 'statechange' && listeners.delete(listener));
    worker.become = (next) => {
      worker.state = next;
      for (const listener of Array.from(listeners)) listener({ type: 'statechange' });
    };
  }
  return worker;
};

// The page's `navigator.serviceWorker`, for the length of a test: Node has a
// navigator of its own, and no service worker in it.
const controlledBy = (t, controller) => {
  const saved = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  const container = { controller };
  Object.defineProperty(globalThis, 'navigator', { value: { serviceWorker: container }, configurable: true });
  t.after(() => {
    if (saved) Object.defineProperty(globalThis, 'navigator', saved);
    else delete globalThis.navigator;
  });
  return container;
};

const closeAll = (t, ...workers) =>
  t.after(() => {
    for (const worker of workers) for (const far of worker.dialled) far.close();
  });

describe('the worker a page dials', () => {
  keepAlive();

  describe('a function, asked on every open', () => {
    it('should ask a worker function on every open, and dial the worker it answers', async (t) => {
      const workers = [fakeWorker('first'), fakeWorker('second')];
      closeAll(t, ...workers);
      let asked = 0;
      const transport = new ClientEventTransport('worker://source');
      const worker = () => workers[asked++];
      await transport.open({ worker });
      assert.deepStrictEqual([asked, transport.active, workers[0].control], [1, true, ['wrpc:connect']]);
      transport.close();
      // The options of the open before it are not kept: the function is.
      await transport.open({});
      assert.deepStrictEqual([asked, transport.active, workers[1].control], [2, true, ['wrpc:connect']]);
      assert.strictEqual(workers[0].dialled.length, 1, 'the worker of the first open was dialled again');
      transport.close();
    });

    it('should wait for an async function, and dial a worker handed over as it is without a turn of the loop', async (t) => {
      const [later, plain] = [fakeWorker('later'), fakeWorker('plain')];
      closeAll(t, later, plain);
      const asynchronous = new ClientEventTransport('worker://async');
      const opening = asynchronous.open({ worker: async () => later });
      assert.strictEqual(later.control.length, 0);
      await opening;
      assert.deepStrictEqual(later.control, ['wrpc:connect']);
      asynchronous.close();
      // As it always did: the connect is posted before open() gives its promise back.
      const direct = new ClientEventTransport('worker://plain');
      const done = direct.open({ worker: plain });
      assert.deepStrictEqual([plain.control, direct.active], [['wrpc:connect'], true]);
      await done;
      direct.close();
    });

    // Not a mistake in a program: nobody to dial YET. The reconnect cycle
    // asks again, where a ConfigError would have been the same answer forever.
    it('should reject an open whose function answers nothing, and ask again on the next', async (t) => {
      const worker = fakeWorker('late');
      closeAll(t, worker);
      const answers = [null, undefined, worker];
      const transport = new ClientEventTransport('worker://nobody');
      const source = () => answers.shift();
      for (let i = 0; i < 2; i++) {
        await assert.rejects(transport.open({ worker: source }), {
          name: 'ClosedError',
          code: 'ALX_ERR_CLOSED',
          message: 'Worker not available',
        });
        assert.strictEqual(transport.active, false);
      }
      await transport.open({ worker: source });
      assert.deepStrictEqual([transport.active, worker.control], [true, ['wrpc:connect']]);
      transport.close();
      // No worker at all stays what it was: a mistake where the client is made.
      await assert.rejects(new ClientEventTransport('worker://none').open({}), { name: 'ConfigError' });
    });

    // The connect deadline terminates the transport, which had nothing open
    // to close: the function's late answer went on to post a connect and
    // announce 'open' — on top of the attempt that followed.
    it('should not open on an answer that comes after the open was given up', async (t) => {
      const worker = fakeWorker('late');
      closeAll(t, worker);
      let answer = null;
      const transport = new ClientEventTransport('worker://slow');
      let opened = 0;
      transport.on('open', () => opened++);
      const opening = transport.open({ worker: () => new Promise((resolve) => void (answer = resolve)) });
      transport.terminate();
      answer(worker);
      await assert.rejects(opening, { name: 'ClosedError', message: 'Connection terminated' });
      assert.deepStrictEqual([transport.active, opened, worker.control], [false, 0, []]);
    });

    it('should hold a worker function to the connect deadline, and dial nobody once it has passed', async (t) => {
      const worker = fakeWorker('late');
      closeAll(t, worker);
      let answer = null;
      const connecting = WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: () => new Promise((resolve) => void (answer = resolve)),
        connectTimeout: 30,
        reconnect: false,
        logger: false,
      });
      await assert.rejects(connecting, { code: 408 });
      answer(worker);
      await new Promise((resolve) => setImmediate(resolve));
      assert.deepStrictEqual(worker.control, []);
    });

    it('should ask the function again when the client reconnects', async (t) => {
      const workers = [fakeWorker('first'), fakeWorker('second')];
      closeAll(t, ...workers);
      let asked = 0;
      const client = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: () => workers[Math.min(asked++, 1)],
        heartbeat: { interval: 15, timeout: 30 },
        reconnect: { minDelay: 5, maxDelay: 5 },
        logger: false,
      });
      client.on('error', noop);
      t.after(() => client.close());
      assert.strictEqual(await client.call('who/answers'), 'first');
      // The first worker is gone: nothing says so but a heartbeat it misses.
      workers[0].alive = false;
      await waitFor(() => workers[1].dialled.length === 1 && client.active, 'the second worker was never dialled');
      assert.strictEqual(await client.call('who/answers'), 'second');
    });
  });

  describe('a ServiceWorker that was replaced', () => {
    const quick = { heartbeat: { interval: 60_000, timeout: 60_000 }, reconnect: { minDelay: 5, maxDelay: 5 } };

    // The documented way to hand one over — `navigator.serviceWorker.controller`,
    // read once — heals itself: no heartbeat is waited for, and the worker
    // that took over is dialled.
    it("should close at once when its ServiceWorker turns redundant, and dial the page's controller", async (t) => {
      const [old, next] = [fakeWorker('v1', 'activated'), fakeWorker('v2', 'activating')];
      closeAll(t, old, next);
      const container = controlledBy(t, old);
      const client = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: old,
        ...quick,
        logger: false,
      });
      client.on('error', noop);
      t.after(() => client.close());
      let closes = 0;
      client.on('close', () => closes++);
      assert.strictEqual(await client.call('who/answers'), 'v1');
      assert.strictEqual(old.listeners.size, 1);
      // The browser activates the new version and moves the page over.
      container.controller = next;
      old.become('redundant');
      assert.deepStrictEqual([closes, client.active], [1, false], 'a heartbeat was waited for');
      await waitFor(() => next.dialled.length === 1 && client.active, 'the worker that took over was never dialled');
      assert.strictEqual(await client.call('who/answers'), 'v2');
      assert.deepStrictEqual(
        [old.dialled.length, old.listeners.size, next.listeners.size],
        [1, 0, 1],
        'the old worker was dialled again, or is still listened to',
      );
    });

    // A browser calls the old worker redundant before it has moved the page
    // to the new one: the controller is still the worker that is over.
    it('should not take a controller that is the worker it holds, and dial the next one once it is there', async (t) => {
      const [old, next] = [fakeWorker('v1', 'activated'), fakeWorker('v2', 'activated')];
      closeAll(t, old, next);
      const container = controlledBy(t, old);
      const client = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: old,
        ...quick,
        logger: false,
      });
      const failures = [];
      client.on('error', (error) => failures.push(error));
      t.after(() => client.close());
      let attempts = 0;
      client.on('reconnecting', () => attempts++);
      old.become('redundant');
      await waitFor(() => attempts >= 3, 'the client gave up on a worker that is not there yet');
      assert.deepStrictEqual([old.dialled.length, client.active], [1, false], 'a redundant worker was dialled again');
      assert.ok(failures.length >= 2 && failures.every((error) => error.message === 'Worker not available'));
      // A page nobody controls any more is the same: nobody to dial.
      container.controller = null;
      const before = attempts;
      await waitFor(() => attempts >= before + 2, 'the client stopped asking');
      container.controller = next;
      await waitFor(() => client.active, 'the worker that took over was never dialled');
      assert.strictEqual(await client.call('who/answers'), 'v2');
    });

    it('should not take a controller that is redundant itself', async (t) => {
      const [old, gone] = [fakeWorker('v1', 'redundant'), fakeWorker('v2', 'redundant')];
      closeAll(t, old, gone);
      controlledBy(t, gone);
      await assert.rejects(new ClientEventTransport('worker://gone').open({ worker: old }), {
        message: 'Worker not available',
      });
      assert.deepStrictEqual([old.control, gone.control], [[], []]);
    });

    it('should replace a redundant worker a function answered as well', async (t) => {
      const [old, next] = [fakeWorker('v1', 'redundant'), fakeWorker('v2', 'activated')];
      closeAll(t, old, next);
      controlledBy(t, next);
      const transport = new ClientEventTransport('worker://stale');
      await transport.open({ worker: () => old });
      assert.deepStrictEqual([old.control, next.control], [[], ['wrpc:connect']]);
      transport.close();
    });

    it('should take its listener off when it closes, and listen to one worker at a time', async (t) => {
      const worker = fakeWorker('v1', 'activated');
      closeAll(t, worker);
      const transport = new ClientEventTransport('worker://listener');
      await transport.open({ worker });
      assert.strictEqual(worker.listeners.size, 1);
      transport.close();
      assert.strictEqual(worker.listeners.size, 0);
      await transport.open({});
      assert.strictEqual(worker.listeners.size, 1);
      // A state that is not its end changes nothing.
      worker.become('activating');
      assert.strictEqual(transport.active, true);
      transport.close();
      // And a word that comes after the close finds nobody.
      worker.become('redundant');
      assert.deepStrictEqual([worker.listeners.size, transport.active], [0, false]);
    });

    it('should leave a dedicated Worker, a SharedWorker and a MessagePort as they were', async (t) => {
      const listened = [];
      const listen = (name) => (type) => listened.push(`${name}:${type}`);
      // A dedicated Worker and a MessagePort can be listened to, and have no state.
      const dedicated = { ...fakeWorker('dedicated'), addEventListener: listen('dedicated') };
      const port = fakeWorker('port');
      const shared = { port, addEventListener: listen('shared') };
      closeAll(t, dedicated, port);
      controlledBy(t, fakeWorker('controller', 'activated'));
      for (const worker of [dedicated, shared]) {
        const transport = new ClientEventTransport('worker://plain');
        await transport.open({ worker });
        assert.strictEqual(transport.active, true);
        transport.close();
      }
      assert.deepStrictEqual(listened, []);
      assert.deepStrictEqual([dedicated.control, port.control], [['wrpc:connect'], ['wrpc:connect']]);
    });
  });

  describe('a port the worker closed', () => {
    it('should close at once, and dial again', async (t) => {
      const worker = fakeWorker('w');
      closeAll(t, worker);
      const reconnect = { minDelay: 10, maxDelay: 10, jitter: false };
      const client = await WrpcClient.connect('ws://page', { transport: ClientEventTransport, worker, reconnect });
      t.after(() => client.close());
      client.on('error', noop);
      assert.strictEqual(await client.call('who/am'), 'w');
      // The worker's proxy was closed, or let this page go.
      worker.dialled[0].close();
      await waitFor(() => worker.dialled.length === 2, 'the page went on posting into a port nobody reads');
      await waitFor(() => client.active, 'never back');
      assert.strictEqual(await client.call('who/am'), 'w');
      // The close of the port before it comes late, and is not the one in use.
      assert.strictEqual(client.active, true);
    });

    it('should not take the close of its own port for the worker’s', async (t) => {
      const worker = fakeWorker('w');
      closeAll(t, worker);
      const client = await WrpcClient.connect('ws://page', {
        transport: ClientEventTransport,
        worker,
        reconnect: false,
      });
      t.after(() => client.close());
      client.close();
      await client.open();
      // A port tells BOTH ends of its close in Node: the first one's is on its way.
      await new Promise((resolve) => setTimeout(resolve, 30));
      assert.strictEqual(client.active, true, 'the close of the old port ended the new connection');
      assert.strictEqual(await client.call('who/am'), 'w');
    });
  });

  describe('online and offline', () => {
    it('should say online and offline to the worker it dialled last', async (t) => {
      const [old, next] = [fakeWorker('v1', 'activated'), fakeWorker('v2', 'activated')];
      closeAll(t, old, next);
      const container = controlledBy(t, old);
      const client = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: old,
        heartbeat: false,
        reconnect: { minDelay: 5, maxDelay: 5 },
        logger: false,
      });
      client.on('error', noop);
      t.after(() => client.close());
      container.controller = next;
      old.become('redundant');
      await waitFor(() => client.active, 'the worker that took over was never dialled');
      WrpcClient.offline();
      WrpcClient.online();
      assert.deepStrictEqual(next.control, ['wrpc:connect', 'wrpc:offline', 'wrpc:online']);
      assert.deepStrictEqual(old.control, ['wrpc:connect']);
    });

    // WrpcClient.online() tells every connection in one loop: a worker that
    // threw stopped it for the connections behind its own.
    it('should go on to the next connection when a worker refuses the word', async (t) => {
      const broken = fakeWorker('broken');
      const post = broken.postMessage;
      broken.postMessage = (message, transfer) => {
        if (message.type === 'wrpc:online' || message.type === 'wrpc:offline') {
          throw new DOMException('The worker is in the redundant state', 'InvalidStateError');
        }
        post(message, transfer);
      };
      const fine = fakeWorker('fine');
      closeAll(t, broken, fine);
      const options = { heartbeat: false, reconnect: false, logger: false };
      const first = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: broken,
        ...options,
      });
      const second = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker: fine,
        ...options,
      });
      t.after(() => {
        first.close();
        second.close();
      });
      WrpcClient.offline();
      WrpcClient.online();
      assert.deepStrictEqual(fine.control, ['wrpc:connect', 'wrpc:offline', 'wrpc:online']);
    });

    it('should say nothing before a worker was dialled', () => {
      const transport = new ClientEventTransport('worker://unopened');
      transport.online();
      transport.offline();
      assert.strictEqual(transport.active, false);
    });
  });
});
