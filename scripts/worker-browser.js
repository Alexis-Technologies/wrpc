'use strict';

// A worker that shares its connection and runs procedures of its own
// (WrpcClientProxy: `client`, `router`) in a real browser:
//
//   node scripts/worker-browser.js           in the installed Chrome, headless
//   node scripts/worker-browser.js --serve   serves the page, for any browser:
//                                            open the address it prints, and it
//                                            prints what that browser came to
//
// Node has no SharedWorker and no Service Worker: what only a browser shows is
// when a worker hears of its first page, what a port does under load, and what
// is left of a page that was reloaded. The page runs every check against a
// SharedWorker, then against a Service Worker, and says what each came to; Chrome
// is made to load it twice, over workers that are there already. Everything is
// bundled from src/ in memory. By hand and not in CI, like the other suites of a
// real implementation (tests/CLAUDE.md).

const http = require('node:http');
const path = require('node:path');

const esbuild = require('esbuild');

const { Server, defineRouter, procedure } = require('../index.js');

const ROOT = path.join(__dirname, '..');
const PORT = Number(process.env.PORT ?? 41_873);
const RPC_PORT = PORT + 1;
const RPC_URL = `ws://127.0.0.1:${RPC_PORT}/api`;

// This run: in the name of its SharedWorker and in the text of its worker, so
// that a tab left open by the run before it — whose workers live as long as
// it does — is not what the page of this one talks to.
const RUN = Date.now().toString(36);

const open = (handler) => procedure({ access: 'public', handler });
const units = (where) => `({
  where: open(async () => '${where}'),
  size: open(async (context, { id }) => {
    let size = 0;
    for await (const chunk of context.client.streams.get(id)) size += chunk.length;
    return size;
  }),
  file: open(async (context, { size }) => {
    const stream = context.client.createStream('file', size);
    stream.writeAll(new Uint8Array(size)).then(() => stream.end()).catch(() => {});
    return stream.id;
  }),
  ticks: open(async function* () {
    for (let i = 0; ; i++) {
      yield i;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }),
})`;

const router = defineRouter({
  far: {
    // oxlint-disable-next-line no-eval -- the same source runs in the worker
    ...eval(units('server')),
    // How many connections the worker that calls has here, told by the name it
    // gave itself: the other kind of worker may be alive beside it, from the
    // last time the page was loaded, and so may another browser's.
    connections: open(async ({ client, server }) => {
      let count = 0;
      for (const each of server.clients) if (each.meta.data.worker === client.meta.data.worker) count++;
      return count;
    }),
  },
});

const WORKER = `
  const { WrpcClient } = require('./src/client.js');
  const { WrpcClientProxy } = require('./src/worker/browser.js');
  const { createRouterHost, defineRouter, procedure } = require('./src/worker/router.js');
  const open = (handler) => procedure({ access: 'public', handler });
  const reconnect = { minDelay: 200, maxDelay: 400 };
  const meta = { worker: self.constructor.name + (self.name ?? '') + ' ${RUN} ' + Math.random().toString(36).slice(2) };
  const client = WrpcClient.start('${RPC_URL}', { reconnect, meta, retry: { attempts: Infinity } });
  client.on('error', () => {});
  const near = ${units('worker')};
  // The worker's own use of the connection: a stream it reads itself.
  near.pull = open(async (context, { size }) => {
    let read = 0;
    for await (const chunk of client.getStream(await client.call('far/file', { size }))) read += chunk.length;
    return read;
  });
  near.shout = open(async () => host.broadcast('near/shouted', 'hello'));
  const host = createRouterHost(defineRouter({ near }), { logger: false });
  new WrpcClientProxy({ client, router: host });
  self.addEventListener('install', () => self.skipWaiting());
  self.addEventListener('activate', (event) => event.waitUntil(self.clients.claim()));
`;

const PAGE = `
  const { connect } = require('./src/client.js');
  const { ClientEventTransport } = require('./src/worker/browser.js');
  const SIZE = 16 * 1024 * 1024;
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  let failed = 0;
  const say = (text, color = '') => {
    const line = document.createElement('div');
    line.textContent = text;
    line.style.color = color;
    document.body.append(line);
    // Said to the script as well: with --serve it prints what a browser it
    // does not drive came to.
    fetch('/said', { method: 'POST', body: text }).catch(() => {});
  };
  const check = async (name, expected, run) => {
    let actual = '';
    try {
      actual = JSON.stringify(await run());
    } catch (error) {
      actual = 'threw ' + error.code + ' ' + error.message;
    }
    const isFine = actual === JSON.stringify(expected);
    if (!isFine) failed++;
    say((isFine ? 'ok    ' : 'FAIL  ') + name + (isFine ? '' : ': ' + actual), isFine ? 'green' : 'red');
  };
  const tab = async (workerOf) => {
    const state = { bytes: 0 };
    class Counting extends ClientEventTransport {
      emit(name, data) {
        if (name === 'message' && typeof data !== 'string') state.bytes += data.byteLength;
        return super.emit(name, data);
      }
    }
    const retry = { attempts: Infinity, minDelay: 100, maxDelay: 300 };
    state.client = await connect('ws://worker', { transport: Counting, worker: await workerOf(), retry, callTimeout: 5000 });
    state.client.on('error', () => {});
    return state;
  };
  const read = async (client, method) => {
    let size = 0;
    for await (const chunk of client.getStream(await client.call(method, { size: SIZE }))) size += chunk.length;
    return size;
  };
  const send = async (client, method) => {
    const stream = client.createStream('up', SIZE);
    const stored = client.call(method, { id: stream.id }, { timeout: 20000 });
    await stream.writeAll(new Uint8Array(SIZE));
    stream.end();
    return stored;
  };
  const refusal = (promise) => promise.then(() => 'answered', (error) => error.code);
  const server = (state) => fetch('/server/' + state, { method: 'POST' });
  const run = async (kind, workerOf) => {
    say('— ' + kind);
    const a = await tab(workerOf);
    const b = await tab(workerOf);
    await a.client.load('near', 'far');
    await check('the first page of the worker is answered', ['worker', 'server'], async () => [
      await a.client.api.near.where(),
      await a.client.api.far.where(),
    ]);
    await check('one connection for the worker and both pages', 1, () => b.client.call('far/connections'));
    await check('a stream the worker reads: nothing of it to a page', [SIZE, 0, 0], async () => [
      await a.client.call('near/pull', { size: SIZE }, { timeout: 20000 }),
      a.bytes,
      b.bytes,
    ]);
    await check('a stream a page reads: nothing of it to the other', [SIZE, SIZE, 0], async () => [
      await read(a.client, 'far/file'),
      await read(a.client, 'near/file'),
      b.bytes,
    ]);
    await check('an upload to each end', [SIZE, SIZE], () =>
      Promise.all([send(a.client, 'near/size'), send(b.client, 'far/size')]),
    );
    await check('an event of the worker reaches both pages', 2, async () => {
      let heard = 0;
      for (const { client } of [a, b]) {
        await client.load('near');
        client.api.near.on('shouted', () => heard++);
      }
      await a.client.call('near/shout');
      await sleep(100);
      return heard;
    });
    const ticks = { near: 0, far: 0 };
    for (const unit of ['near', 'far']) a.client.api[unit].ticks.subscribe({}, { onData: () => ticks[unit]++ });
    await sleep(300);
    await server('stop');
    await sleep(300);
    await check('no server: the worker answers, the server’s is a 503', ['worker', 503], async () => [
      await a.client.call('near/where'),
      await refusal(a.client.call('far/where', {}, { retry: false })),
    ]);
    ticks.near = ticks.far = 0;
    await sleep(500);
    await check('no server: the worker’s feed runs on', [true, 0], async () => [ticks.near > 3, ticks.far]);
    await server('start');
    await sleep(1200);
    ticks.near = ticks.far = 0;
    await sleep(600);
    // Twelve in that time at most: a feed that was opened twice says more.
    // The count itself where it is not one feed's, for whoever reads the line.
    const once = (count) => (count > 3 && count < 16) || count;
    await check('a server again: both feeds, each once', [true, true], async () => [once(ticks.near), once(ticks.far)]);
    a.client.close();
    await check('a page closed: the other goes on', ['worker', 'server'], async () => [
      await b.client.call('near/where'),
      await b.client.call('far/where'),
    ]);
    return b;
  };
  const main = async () => {
    await server('start');
    await run('SharedWorker', async () => new SharedWorker('/worker.js', { name: 'shared-${RUN}' }));
    await navigator.serviceWorker.register('/worker.js');
    await navigator.serviceWorker.ready;
    await run('Service Worker', async () => (await navigator.serviceWorker.ready).active);
    say('— a worker that starts without a server');
    await server('stop');
    const c = await tab(async () => new SharedWorker('/worker.js', { name: 'offline-' + Date.now() }));
    await check('it answers', 'worker', () => c.client.call('near/where'));
    await check('load() of its own units does not wait', true, async () => {
      const started = Date.now();
      await c.client.load('near');
      return Date.now() - started < 1500;
    });
    await server('start');
    await check('and reaches the server once there is one', 'server', () => c.client.call('far/where'));
    say(failed === 0 ? 'ALL FINE' : failed + ' FAILED', failed === 0 ? 'green' : 'red');
  };
  main().catch((error) => say('FAILED: ' + error.stack, 'red'));
`;

const bundle = async (contents) => {
  const result = await esbuild.build({
    stdin: { contents, resolveDir: ROOT, sourcefile: 'entry.js' },
    bundle: true,
    platform: 'browser',
    conditions: ['browser'],
    format: 'iife',
    write: false,
    logLevel: 'silent',
  });
  return result.outputFiles[0].text;
};

const isServing = process.argv.includes('--serve');

// Whose line it is, by what the browser calls itself: Chrome says Safari too,
// and Safari alone says neither of the other two.
const browserOf = (agent = '') => {
  if (agent.includes('Firefox/')) return 'firefox';
  if (agent.includes('Chrome/')) return 'chrome ';
  return agent.includes('Safari/') ? 'safari ' : 'browser';
};

let server = null;
const states = {
  async start() {
    if (server !== null) return;
    server = new Server({
      router,
      host: '127.0.0.1',
      port: RPC_PORT,
      protocol: 'http',
      logger: false,
      cors: { origins: [`http://127.0.0.1:${PORT}`, `http://localhost:${PORT}`] },
    });
    await server.listen();
  },
  async stop() {
    const stopped = server;
    server = null;
    await stopped?.close();
  },
};

const main = async () => {
  await states.start();
  const scripts = { '/worker.js': await bundle(WORKER), '/page.js': await bundle(PAGE) };
  const site = http.createServer(async (request, response) => {
    if (request.method === 'POST' && request.url === '/said') {
      let text = '';
      for await (const chunk of request.setEncoding('utf8')) text += chunk;
      if (isServing) console.log(`${browserOf(request.headers['user-agent'])}  ${text}`);
      return void response.end();
    }
    if (request.method === 'POST') {
      await states[request.url.slice('/server/'.length)]?.();
      return void response.end();
    }
    const script = scripts[request.url];
    response.setHeader('Content-Type', script ? 'text/javascript; charset=utf-8' : 'text/html; charset=utf-8');
    response.end(script ?? '<!doctype html><title>wRPC worker</title><body><script src="/page.js"></script>');
  });
  await new Promise((resolve) => site.listen(PORT, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${PORT}/`;
  if (isServing) return void console.log(url);
  const { chromium } = require('playwright-core');
  const browser = await chromium.launch({ channel: process.env.WRPC_BROWSER_CHANNEL ?? 'chrome', headless: true });
  try {
    const page = await browser.newPage();
    for (const load of ['first load', 'reload']) {
      if (load === 'reload') await page.reload();
      else await page.goto(url);
      const over = page.getByText(/^(ALL FINE|\d+ FAILED|FAILED: )/);
      await over.waitFor({ timeout: 120_000 });
      console.log(`=== ${load}\n${(await page.locator('body > div').allTextContents()).join('\n')}`);
      if (!(await over.textContent()).startsWith('ALL')) process.exitCode = 1;
    }
  } finally {
    await browser.close();
    site.close();
    await states.stop();
  }
};

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
