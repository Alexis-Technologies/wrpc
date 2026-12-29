'use strict';

// The packages a mixed deployment runs side by side: this tree, the
// PUBLISHED 1.0 (the `wrpc-v1` devDependency alias — `npm:@alexify/wrpc@1.0.0`),
// the PUBLISHED 2.0.1 (`wrpc-v2` — `npm:@alexify/wrpc@2.0.1`) and the
// PUBLISHED 3.0.0 (`wrpc-v3` — `npm:@alexify/wrpc@3.0.0`), test-only like
// every other devDependency. 3.0.0 is here for the peer 2.0.1 is not: one
// that knows `cancel` and not `pace` — and for the one place two releases of
// this package talk to each other inside ONE deployment, a worker shared by
// tabs that loaded their bundle a release apart. 2.0.1 is here because the revision cannot
// tell it from this tree — both speak `wrpc.v2` — so what was added after
// it is asked for by a field it does not know (`cancel` on a stream's
// announcement), and "an older 2.x peer is spoken to as before" is a claim
// about a package that shipped. Not a *.test.js: node --test must not run
// helpers. A machine without an alias installed skips its suite, the way the
// adapter suites skip a missing framework.

const path = require('node:path');
const vm = require('node:vm');

const { WrpcClientProxy, ClientEventTransport } = require('../../src/worker/index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');

// This tree, with what every release before 5.0 had in its main entry.
const next = { ...require('../../index.js'), WrpcClientProxy };

const optional = (name) => {
  try {
    return require(name);
  } catch {
    return null;
  }
};

const legacy = optional('wrpc-v1');
if (legacy) optional('wrpc-v1/sse');
const previous = optional('wrpc-v2');
const last = optional('wrpc-v3');
// A skip is a broken environment where the alias IS expected — CI installs
// every devDependency — and used to pass green with every case skipped, the
// guard of the alias included (tests/broker/support.js has the same rule).
if (!legacy && process.env.WRPC_INTEGRATION_STRICT) {
  throw new Error(
    'wrpc-v1 (the published 1.0) is not installed — WRPC_INTEGRATION_STRICT is set: a skip would hide a broken environment',
  );
}
if (!previous && process.env.WRPC_INTEGRATION_STRICT) {
  throw new Error(
    'wrpc-v2 (the published 2.0.1) is not installed — WRPC_INTEGRATION_STRICT is set: a skip would hide a broken environment',
  );
}
if (!last && process.env.WRPC_INTEGRATION_STRICT) {
  throw new Error(
    'wrpc-v3 (the published 3.0.0) is not installed — WRPC_INTEGRATION_STRICT is set: a skip would hide a broken environment',
  );
}

const TRANSPORTS = { sse: ClientSseTransport, event: ClientEventTransport };

// The downloads a connection opened and has not written yet (`hold`).
const held = new WeakMap();

// One router, defined with the library that serves it: `echo/say` answers
// its arguments, `echo/nudge` sends them back as an event first.
const routerOf = (lib) =>
  lib.defineRouter({
    echo: {
      say: lib.procedure({ access: 'public', handler: async (_context, args) => args }),
      // What the server observed of the connection: one declared header, the
      // declared data, and the connect URL (where a query carrier shows).
      seen: lib.procedure({
        access: 'public',
        handler: async (context) => {
          const { headers, data, url } = context.client.meta;
          return { tenant: headers['x-tenant'] ?? null, data: { ...data }, url };
        },
      }),
      nudge: lib.procedure({
        access: 'public',
        handler: async (context, args) => {
          context.client.sendEvent('echo/poke', args);
          return true;
        },
      }),
      // A binary stream each way: an upload read to its end, a download
      // of `size` bytes written a microtask after the id is answered.
      upload: lib.procedure({
        access: 'public',
        handler: async (context, { id }) => {
          const stream = context.client.getStream(id);
          let size = 0;
          for await (const chunk of stream) size += chunk.length;
          return { name: stream.name, size };
        },
      }),
      download: lib.procedure({
        access: 'public',
        handler: async (context, { size, pieces = 1 }) => {
          const stream = context.client.createStream('down', size);
          queueMicrotask(() => {
            for (let i = 0; i < pieces; i++) stream.write(new Uint8Array(size / pieces).fill(i + 1));
            stream.end();
          });
          return stream.id;
        },
      }),
      // A download announced and held until its caller says that it reads —
      // then written in ONE burst, as a release that keeps to no limit
      // writes: `download` above is all sent before its id is answered, so
      // it reaches a stream nobody reads yet and never a reader.
      hold: lib.procedure({
        access: 'public',
        handler: async (context, { size }) => {
          const stream = context.client.createStream('held', size);
          if (!held.has(context.client)) held.set(context.client, new Map());
          held.get(context.client).set(stream.id, stream);
          return stream.id;
        },
      }),
      flood: lib.procedure({
        access: 'public',
        handler: async (context, { id, size, pieces }) => {
          const stream = held.get(context.client).get(id);
          for (let i = 0; i < pieces; i++) stream.write(new Uint8Array(size / pieces).fill(i + 1));
          stream.end();
          return true;
        },
      }),
      // A reader that lets go of an upload, and a download written a piece
      // a turn for as long as the writable takes one (`closed` is in 1.0).
      refuse: lib.procedure({
        access: 'public',
        handler: async (context, { id }) => {
          await context.client.getStream(id).terminate();
          return true;
        },
      }),
      pour: lib.procedure({
        access: 'public',
        handler: async (context, { size, piece = 16 * 1024 }) => {
          const stream = context.client.createStream('pour', size);
          queueMicrotask(async () => {
            for (let sent = 0; sent < size && !stream.closed; sent += piece) {
              stream.write(new Uint8Array(piece));
              await new Promise((resolve) => setImmediate(resolve));
            }
            stream.end();
          });
          return stream.id;
        },
      }),
      // Bytes MADE on the server, in a result and in an event — what a 1.0
      // client's own bytes never are: they reach the server as 1.0 JSON.
      make: lib.procedure({ access: 'public', handler: async () => ({ blob: Uint8Array.of(1, 2, 3) }) }),
      blast: lib.procedure({
        access: 'public',
        handler: async (context) => {
          context.client.sendEvent('echo/poke', { blob: Uint8Array.of(1, 2, 3) });
          return true;
        },
      }),
    },
  });

/** Boots `lib`'s Server on a free port; teardown is registered before anything can fail. */
const boot = async (t, lib, options = {}) => {
  const server = new lib.Server({
    host: '127.0.0.1',
    port: 0,
    protocol: 'http',
    logger: false,
    timeouts: { bind: 50 },
    router: routerOf(lib),
    ...options,
  });
  await server.listen();
  t.after(() => server.close());
  const { port } = server.address();
  const { basePath } = server.rpc;
  return { server, ws: `ws://127.0.0.1:${port}${basePath}`, http: `http://127.0.0.1:${port}${basePath}` };
};

// A transport is a class here and was a name in every release before 5.0:
// a case says the name, for either.
const transportsOf = (lib, name) => (lib === next ? TRANSPORTS[name] : name);

/** Connects `lib`'s client (no heartbeat, no reconnect) with `echo` loaded. */
const connect = async (t, lib, url, { transport, ...options } = {}) => {
  // 1.0's worker transport is ONE instance per process (2.0 builds one per
  // connect): without this an earlier test's closed client still hears a
  // later one's answers, and says so on the console.
  if (options.worker && lib === legacy) lib.WrpcClient.transport.event.instance = null;
  // Before 5.0 a worker was enough to say which transport it is dialled by.
  if (options.worker && lib === next) transport = 'event';
  if (transport !== undefined) options.transport = transportsOf(lib, transport);
  const client = await lib.WrpcClient.connect(url, { heartbeat: false, reconnect: false, ...options });
  t.after(() => void client.close());
  await client.load('echo');
  return client;
};

/**
 * A download of `size` bytes written in ONE burst of `pieces` chunks once
 * its reader is there — what a release that keeps to no limit does — read a
 * chunk a turn, by a reader slower than its sender. Answers the first byte
 * of each chunk in the order they came out: chunk `i` is filled with `i + 1`.
 */
const sip = async (client, size, pieces) => {
  const id = await client.api.echo.hold({ size });
  const readable = client.getStream(id);
  const marks = [];
  // Reading before the first byte is sent: the loop asks for a chunk at once.
  const reading = (async () => {
    for await (const chunk of readable) {
      marks.push(chunk[0]);
      await new Promise((resolve) => setImmediate(resolve));
    }
  })();
  await client.api.echo.flood({ id, size, pieces });
  await reading;
  return marks;
};

// The BROWSER build of this tree's client, bundled the way an application's
// bundler does it (the `browser` field map swaps the platform halves in) and
// evaluated here: Node has the WebSocket, btoa and TextEncoder it needs. It
// is the only way to drive what a page does on a handshake — a Node client
// sends real request headers and never reaches the carrier tokens.
let bundled = null;
const browserBuild = () => {
  bundled ??= (async () => {
    const esbuild = require('esbuild');
    const result = await esbuild.build({
      // The main entry and the hooks a page of its own hands to connect().
      stdin: {
        contents: "module.exports = { ...require('./index.browser.js'), ...require('./client/hooks.js') };",
        resolveDir: path.join(__dirname, '..', '..', 'src'),
      },
      bundle: true,
      platform: 'browser',
      format: 'cjs',
      write: false,
      logLevel: 'silent',
    });
    const module = { exports: {} };
    const wrapped = `(function (module, exports) {${result.outputFiles[0].text}\n})`;
    vm.runInThisContext(wrapped, { filename: 'wrpc.browser.bundle.js' })(module, module.exports);
    return module.exports;
  })();
  return bundled;
};

module.exports = { next, legacy, previous, last, boot, connect, routerOf, browserBuild, sip };
