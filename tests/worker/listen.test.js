'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const net = require('node:net');
const path = require('node:path');
const { MessageChannel } = require('node:worker_threads');

const { createWorkers, serveWorker } = require('../../src/worker/index.js');
const { listeningOf } = require('../../src/worker/listen.js');
const { connect } = require('../../index.js');
const { connectClient } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');

const fixture = (name) => path.join(__dirname, 'fixtures', name);
const WEB = fixture('web.js');
const CPU = fixture('cpu.js');
const HOST = '127.0.0.1';

const listenOn = (options) =>
  new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(options, () => resolve(server));
  });

const freePort = async () => {
  const server = await listenOn({ host: HOST, port: 0 });
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
};

// Whether two listeners share a port here, asked without the code under test.
const canShare = async () => {
  const servers = [];
  try {
    servers.push(await listenOn({ host: HOST, port: 0, reusePort: true }));
    servers.push(await listenOn({ host: HOST, port: servers[0].address().port, reusePort: true }));
    return true;
  } catch {
    return false;
  } finally {
    for (const server of servers) server.close();
  }
};

const start = async (t, groups, options) => {
  const workers = createWorkers(groups, { logger: false, ...options });
  t.after(() => workers.close());
  await workers.start();
  return workers;
};
const portsOf = (workers, group = 'web') => workers.pool(group).threads.map(({ address }) => address.port);

// One of its threads died, and another is in its place.
const replaced = (workers) =>
  waitFor(() => {
    const { restarts, ready, size } = workers.pool('web').stats;
    return restarts === 1 && ready === size;
  }, 'another thread');

// One call on a connection of its own.
const call = (port, method, args = {}, headers = {}) =>
  new Promise((resolve, reject) => {
    const options = {
      host: HOST,
      port,
      path: '/api',
      method: 'POST',
      agent: false,
      headers: { 'content-type': 'application/json', ...headers },
    };
    const request = http.request(options, async (answer) => {
      let text = '';
      try {
        for await (const chunk of answer) text += chunk;
        resolve({ status: answer.statusCode, headers: answer.headers, ...(text !== '' && JSON.parse(text)) });
      } catch (error) {
        reject(error);
      }
    });
    request.on('error', reject);
    request.end(JSON.stringify({ type: 'call', id: '1', method, args }));
  });

const isRefused = (port) => assert.rejects(call(port, 'info/thread'), { code: 'ECONNREFUSED' });

describe('a group that listens', () => {
  it('should refuse what it cannot make sense of', async (t) => {
    const refused = (options, message) =>
      assert.throws(() => createWorkers({ web: { file: WEB, ...options } }), { name: 'ConfigError', message });
    refused({ listen: 8000 }, /listen must be an object/);
    refused({ listen: {} }, /listen needs a port, or ports/);
    refused({ listen: { port: 1, ports: [1] } }, /listen needs a port, or ports/);
    refused({ listen: { port: 70_000 } }, /listen\.port must be a port/);
    refused({ listen: { port: 1, hots: '' } }, /unknown option 'hots'/);
    refused({ listen: { port: 1, host: '' } }, /listen\.host must be/);
    refused({ listen: { ports: [] } }, /must be an array of ports/);
    refused({ listen: { ports: [8000, '1'] } }, /listen\.ports\[1\] must be a port/);
    refused({ listen: { ports: [8000, 8000] } }, /names 8000 twice/);
    refused({ listen: { ports: [1, 2] }, size: 3 }, /2 listen\.ports for 3 threads/);

    const failing = (group, message) =>
      assert.rejects(start(t, { web: { size: 1, listen: { port: 0, host: HOST }, ...group } }), { message });
    await failing({ file: fixture('plain.js') }, /a group with listen needs a function that answers a server/);
    const port = await freePort();
    const deaf = { file: WEB, workerData: { kind: 'deaf' }, listen: { port } };
    await failing(deaf, /its server listens on \d+, not on \d+: give it \.\.\.host\.listen/);
    // Whatever the group is, the word of the system is not taken for another.
    await failing({ file: WEB, listen: { port: 0, host: '203.0.113.1' } }, /EADDRNOTAVAIL/);
    if (process.platform !== 'linux') return;
    await failing({ file: WEB, size: 2, listen: { port: 0, host: '203.0.113.1' } }, /EADDRNOTAVAIL/);
  });

  it('should say what to do where one port cannot be shared', { skip: process.platform === 'linux' }, async (t) => {
    await assert.rejects(start(t, { web: { file: WEB, size: 2, listen: { port: 0, host: HOST } } }), {
      name: 'ConfigError',
      message: /2 threads cannot listen on one port here.*Give it ports, one for each thread, or size: 1/,
    });
  });

  it('should let nobody in before every group can work', async (t) => {
    const port = await freePort();
    const groups = {
      web: { file: WEB, listen: { ports: [port], host: HOST } },
      slow: { file: fixture('slow.js'), size: 1 },
    };
    const starting = start(t, groups);
    const loaded = new Promise((resolve) => setTimeout(resolve, 250));
    await loaded;
    await isRefused(port);
    const workers = await starting;
    assert.strictEqual((await call(port, 'info/thread')).result, workers.pool('web').threads[0].threadId);
    assert.strictEqual(workers.pool('web').listens, true);
    await workers.close();
    await isRefused(port);
  });

  it('should keep its ports and its sessions as its threads are replaced', async (t) => {
    const workers = await start(t, { web: { file: WEB, listen: { ports: [0, 0], host: HOST } } });
    const ports = portsOf(workers);
    assert.notStrictEqual(ports[0], ports[1]);
    const { headers } = await call(ports[0], 'auth/signIn', { id: 'ada' });
    const cookie = headers['set-cookie'][0].split(';')[0];
    const before = await Promise.all(ports.map(async (port) => (await call(port, 'info/thread')).result));
    await workers.restart('web', { drain: 100 });
    assert.deepStrictEqual(portsOf(workers), ports);
    const after = await Promise.all(ports.map(async (port) => (await call(port, 'info/thread')).result));
    for (const threadId of after) assert.ok(!before.includes(threadId));
    assert.deepStrictEqual((await call(ports[1], 'auth/visit', {}, { cookie })).result, { id: 'ada', visits: 1 });
    // One that died is on its port again as well.
    await assert.rejects(call(ports[0], 'work/die'));
    await replaced(workers);
    assert.deepStrictEqual((await call(ports[0], 'auth/visit', {}, { cookie })).result, { id: 'ada', visits: 2 });
  });

  it('should finish what came in, and take nothing more, as it closes', async (t) => {
    const workers = await start(t, {
      web: { file: WEB, listen: { ports: [0], host: HOST } },
      cpu: { file: CPU, size: 1 },
    });
    const [port] = portsOf(workers);
    // The one in another group: that is closed after this one.
    const running = [call(port, 'work/wait', { ms: 250 }), call(port, 'work/heavy', { ms: 250 })];
    await waitFor(() => workers.pool('cpu').stats.calls === 1, 'the calls to run');
    const closing = workers.close({ drain: 3000 });
    await waitFor(async () => {
      try {
        const { error } = await call(port, 'info/thread');
        return error?.code === 503;
      } catch {
        return true;
      }
    }, 'the door to close');
    for (const { status } of await Promise.all(running)) assert.strictEqual(status, 200);
    const started = Date.now();
    await closing;
    assert.ok(Date.now() - started < 2000, 'nothing waits for the whole of the drain');
  });

  it('should replace a thread that answers nobody, though no work of the group is late', async (t) => {
    const workers = await start(t, { web: { file: WEB, stallTimeout: 200, listen: { ports: [0], host: HOST } } });
    const [port] = portsOf(workers);
    const { result: threadId } = await call(port, 'info/thread');
    await assert.rejects(call(port, 'work/spin', { ms: 600_000 }));
    await replaced(workers);
    assert.notStrictEqual((await call(port, 'info/thread')).result, threadId);
  });

  it('should leave computing to a group that does not listen', async (t) => {
    const workers = await start(t, {
      web: { file: WEB, listen: { ports: [0], host: HOST } },
      cpu: { file: CPU, size: 1 },
    });
    const [port] = portsOf(workers);
    const client = await connectClient(t, `ws://${HOST}:${port}/api`);
    const heavy = client.call('work/heavy', { ms: 400 });
    await waitFor(() => workers.pool('cpu').stats.calls === 1, 'the call to run');
    const started = Date.now();
    for (let i = 0; i < 20; i++) await client.call('info/thread');
    assert.ok(Date.now() - started < 300, `twenty calls took ${Date.now() - started} ms`);
    assert.strictEqual(await heavy, workers.pool('cpu').threads[0].threadId);
  });

  it('should not run a handler in a thread that listens for want of a name', async (t) => {
    const listen = { ports: [0], host: HOST };
    const several = { web: { file: WEB, listen }, cpu: { file: CPU, size: 1 }, more: { file: CPU, size: 1 } };
    await assert.rejects(
      start(t, several),
      /work\/heavy: worker needs a group that does not listen: there are web, cpu, more/,
    );
  });

  it('should have another in the place of one that could not take the port over', async (t) => {
    const heard = [];
    const spawn = () => {
      const { port1, port2 } = new MessageChannel();
      const listen = async () => {
        heard.push('listen');
        if (heard.length === 3) throw Object.assign(new Error('taken'), { code: 'EADDRINUSE' });
      };
      const close = () => void heard.push('close');
      serveWorker(() => ({ listen, close, address: () => `/tmp/${heard.length}.sock` })).attach(port2);
      return port1;
    };
    const workers = await start(t, { web: { spawn, size: 1, listen: { port: 0 } } });
    // What says no port is not asked about one.
    assert.strictEqual(workers.pool('web').threads[0].address, null);
    await assert.rejects(workers.restart('web'), { code: 'EADDRINUSE' });
    await waitFor(() => workers.pool('web').stats.ready === 1, 'another');
    assert.deepStrictEqual(heard, ['listen', 'close', 'listen', 'listen']);
  });

  for (const kind of ['fastify', 'express']) {
    it(`should do with ${kind} in its threads`, async (t) => {
      const listen = { ports: [0, 0], host: HOST };
      const web = { file: WEB, listen, workerData: { kind } };
      const workers = await start(t, { web, cpu: { file: CPU, size: 1 } });
      const ports = portsOf(workers);
      const { headers } = await call(ports[0], 'auth/signIn', { id: 'ada' });
      const cookie = headers['set-cookie'][0].split(';')[0];
      assert.strictEqual((await call(ports[1], 'auth/visit', {}, { cookie })).result.visits, 1);
      assert.strictEqual(
        (await call(ports[1], 'work/heavy', { ms: 1 })).result,
        workers.pool('cpu').threads[0].threadId,
      );
      const clients = [];
      const heard = [];
      for (const port of ports) {
        const client = await connectClient(t, `ws://${HOST}:${port}/api`);
        await client.load('room');
        client.api.room.on('said', ({ text }) => heard.push(text));
        await client.call('room/join', { room: 'lobby' });
        clients.push(client);
      }
      await waitFor(async () => {
        await clients[0].call('room/say', { room: 'lobby', text: 'hi' });
        return heard.length >= 3;
      }, 'both rooms');
      // By its stream at one, its calls at the other: the body its host had parsed.
      const { body, controller } = await openStream(ports[0]);
      t.after(() => controller.abort());
      const { channel } = JSON.parse(/event: ready\ndata: (.*)\n/.exec(await body.until('event: ready'))[1]);
      const posted = await call(ports[1], 'room/ask', { room: 'nobody' }, { 'x-wrpc-channel': channel });
      assert.strictEqual(posted.status, 202);
      await body.until('"result":[]');
    });
  }
});

const openStream = async (port) => {
  const controller = new AbortController();
  const answer = await fetch(`http://${HOST}:${port}/api/events`, { signal: controller.signal });
  let text = '';
  void (async () => {
    const decoder = new TextDecoder();
    for await (const chunk of answer.body) text += decoder.decode(chunk);
  })().catch(() => {});
  const until = async (part) => {
    await waitFor(() => text.includes(part), part);
    return text;
  };
  return { body: { until }, controller };
};

describe('whether a port can be shared', () => {
  // Listeners of a system told what to say, and those of them still open.
  const system = (t, answers) => {
    const open = new Set();
    t.mock.method(net, 'createServer', () => {
      const listeners = {};
      const server = {
        once: (name, listener) => void (listeners[name] = listener),
        listen: ({ port, reusePort }, resolve) => {
          assert.strictEqual(reusePort, true);
          const code = answers.shift();
          if (code !== null) return void listeners.error(Object.assign(new Error(code), { code }));
          server.port = port === 0 ? 4321 : port;
          open.add(server);
          resolve();
        },
        address: () => ({ port: server.port }),
        close: (resolve) => {
          open.delete(server);
          resolve();
        },
      };
      return server;
    });
    return open;
  };

  it('should be asked with two listeners, and hold a port of any until the threads have it', async (t) => {
    const open = system(t, [null, null]);
    const { listening, size } = listeningOf('web', { port: 0, host: HOST }, 3, 1);
    assert.strictEqual(size, 3);
    await listening.prepare();
    assert.strictEqual(open.size, 1);
    assert.deepStrictEqual(listening.optionsFor(2), { port: 4321, reusePort: true, host: HOST });
    listening.accept(2, { port: 4321 });
    assert.throws(() => listening.accept(2, { port: 1 }), { name: 'ConfigError' });
    await listening.settle();
    await listening.settle();
    assert.strictEqual(open.size, 0);
  });

  it('should hold nothing where the port was given', async (t) => {
    const open = system(t, [null, null]);
    const { listening, size } = listeningOf('web', { port: 8000 }, undefined, 2);
    assert.strictEqual(size, 2);
    await listening.prepare();
    assert.strictEqual(open.size, 0);
    assert.deepStrictEqual(listening.optionsFor(1), { port: 8000, reusePort: true });
  });

  it('should be no where the system says so, or takes the option and does nothing about it', async (t) => {
    for (const answers of [['ENOTSUP'], [null, 'EADDRINUSE']]) {
      const open = system(t, answers);
      const { listening } = listeningOf('web', { port: 8000 }, 2, 1);
      await assert.rejects(listening.prepare(), { name: 'ConfigError', message: /cannot listen on one port here/ });
      assert.strictEqual(open.size, 0);
      t.mock.restoreAll();
    }
    system(t, ['EACCES']);
    const { listening } = listeningOf('web', { port: 80 }, 2, 1);
    await assert.rejects(listening.prepare(), { code: 'EACCES' });
  });
});

describe('a group on one port', async () => {
  const skip = (await canShare()) ? false : 'two listeners cannot share a port here';

  it('should share it out, and outlive any of its threads', { skip }, async (t) => {
    const workers = await start(t, { web: { file: WEB, size: 3, listen: { port: 0, host: HOST } } });
    const ports = new Set(portsOf(workers));
    assert.strictEqual(ports.size, 1);
    const [port] = ports;
    const seen = new Set();
    await waitFor(async () => {
      seen.add((await call(port, 'info/thread')).result);
      return seen.size === 3;
    }, 'a connection for each');
    // Those of the one that dies fail; no other does.
    const [{ threadId }] = workers.pool('web').threads;
    const client = await connect(`ws://${HOST}:${port}/api`, { heartbeat: false, logger: false });
    t.after(() => client.close());
    while ((await call(port, 'info/thread')).result !== threadId);
    await waitFor(async () => {
      const dying = await connect(`ws://${HOST}:${port}/api`, { heartbeat: false, reconnect: false, logger: false });
      try {
        if ((await dying.call('info/thread')) !== threadId) return false;
        await assert.rejects(dying.call('work/die'));
        return true;
      } finally {
        dying.close();
      }
    }, 'its end');
    for (let i = 0; i < 20; i++) assert.strictEqual((await call(port, 'info/thread')).status, 200);
    await replaced(workers);
  });

  it('should be replaced under load, and answer every call it began', { skip }, async (t) => {
    const workers = await start(t, { web: { file: WEB, size: 2, listen: { port: 0, host: HOST } } });
    const [port] = portsOf(workers);
    const before = new Set(workers.pool('web').threads.map(({ threadId }) => threadId));
    const load = { isOver: false };
    const failures = [];
    const served = new Set();
    let reset = 0;
    let refused = 0;
    const caller = async () => {
      while (!load.isOver) {
        try {
          const { status, result, error } = await call(port, 'work/wait', { ms: 5 });
          // Taken by a listener as it closed: a server that stops begins no
          // call, and says so with the code that sends its client elsewhere.
          if (status === 503) refused++;
          else if (status === 200) served.add(result);
          else failures.push(error ?? status);
        } catch (error) {
          // Given by the kernel to a listener that closed before it took it:
          // a connection that never came in, and the client's to make again.
          if (error.code === 'ECONNRESET') reset++;
          else failures.push(error);
        }
      }
    };
    const callers = Array.from({ length: 8 }, caller);
    await workers.restart('web', { drain: 2000 });
    load.isOver = true;
    await Promise.all(callers);
    assert.deepStrictEqual(failures, []);
    // Two listeners closed, with eight callers: no more than one each at a time.
    assert.ok(reset + refused <= 16, `${reset} connections reset, ${refused} calls refused`);
    assert.ok([...served].some((threadId) => !before.has(threadId)));
  });

  it('should serve an event stream wherever its calls come', { skip }, async (t) => {
    const workers = await start(t, { web: { file: WEB, size: 3, listen: { port: 0, host: HOST } } });
    const [port] = portsOf(workers);
    const { body, controller } = await openStream(port);
    t.after(() => controller.abort());
    const { channel } = JSON.parse(/event: ready\ndata: (.*)\n/.exec(await body.until('event: ready'))[1]);
    for (let i = 0; i < 30; i++) {
      assert.strictEqual((await call(port, 'info/thread', {}, { 'x-wrpc-channel': channel })).status, 202);
    }
  });
});
