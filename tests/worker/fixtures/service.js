'use strict';

// A service a thread answers for: calls, feeds, events, streams — and what
// tells one thread from another.

const { threadId } = require('node:worker_threads');

const { serveWorker, ClientWorkerTransport } = require('../../../src/worker/index.js');
const { defineRouter, procedure, connect } = require('../../../index.js');

const open = (handler, options) => procedure({ access: 'public', handler, ...options });

const pause = (ms, signal) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener('abort', () => {
      clearTimeout(timer);
      reject(signal.reason);
    });
  });

const routerOf = (host, seen = { cancelled: 0, events: [] }) =>
  defineRouter({
    info: {
      where: open(async () => ({ threadId, group: host?.group, slot: host?.slot })),
      seen: open(async () => seen),
      who: procedure({ handler: async (context) => context.session.state }),
      meta: open(async (context) => ({ headers: context.meta.headers, data: context.meta.data })),
    },
    work: {
      echo: open(async (_context, args) => args),
      fail: open(async () => {
        throw Object.assign(new Error('not yours'), { code: 403, details: { why: 'x' }, expose: true });
      }),
      wait: open(async ({ signal }, { ms }) => {
        try {
          await pause(ms, signal);
        } catch (error) {
          seen.cancelled++;
          throw error;
        }
        return ms;
      }),
      spin: open(async (_context, { ms }) => {
        const until = Date.now() + ms;
        while (Date.now() < until);
        return ms;
      }),
      die: open(async () => process.exit(0)),
    },
    feed: {
      count: open(async function* (_context, { to }) {
        for (let n = 1; n <= to; n++) yield { n, threadId };
      }),
      forever: open(async function* ({ signal }) {
        for (let n = 0; !signal.aborted; n++) {
          yield n;
          await pause(5);
        }
      }),
      on: {
        said: open(
          async (context, data) => void (seen.events.push(data), context.client.sendEvent('feed/heard', data)),
        ),
      },
      emits: { heard: {} },
    },
    file: {
      up: open(async ({ client }, { id }) => {
        let size = 0;
        for await (const chunk of client.getStream(id)) size += chunk.length;
        return { size };
      }),
      down: open(async ({ client }, { size }) => {
        const stream = client.createStream('down', size);
        void stream.writeAll(new Uint8Array(size).fill(7)).then(() => stream.end());
        return { id: stream.id };
      }),
    },
    relay: {
      // From this thread to one of another group, as its client.
      where: open(async (_context, { group, mode = 'session' }) => {
        const client = await connect(`worker://${group}`, {
          transport: ClientWorkerTransport,
          workers: host.workers,
          mode,
        });
        try {
          return await client.call('info/where', {});
        } finally {
          client.close();
        }
      }),
    },
  });

module.exports = serveWorker((host) => ({ router: routerOf(host), logger: false }));
module.exports.routerOf = routerOf;
