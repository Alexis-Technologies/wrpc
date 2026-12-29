'use strict';

// A worker of this tree that shares its client's connection with its pages,
// and runs procedures of its own (WrpcClientProxy, `client` and `router`),
// between ends of the published releases: a tab that loaded its bundle a
// release ago on one side of it, a server nobody has upgraded on the other.
// Neither was told of either option, and neither has to be.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { next, legacy, previous, last, boot, connect, unitOf } = require('./peers.js');
const { createRouterHost } = require('../../src/worker/router.js');
const { workerScope } = require('../helpers/worker.js');

const MIB = 1024 * 1024;

const RELEASES = { '1.0': legacy, '2.0.1': previous, '3.0.0': last, 'this tree': next };

// The same procedures as the server's `echo`, in the worker, under `local`.
const localRouter = () => createRouterHost(next.defineRouter({ local: unitOf(next) }));

const bytesOf = (value) => Array.from(value instanceof Uint8Array ? value : Object.values(value.data ?? value));

const upload = async (page, unit, size) => {
  const stream = page.createStream('up.bin', size);
  const received = page.api[unit].upload({ id: stream.id });
  for (let sent = 0; sent < size; sent += 64 * 1024) stream.write(new Uint8Array(64 * 1024));
  stream.end();
  return (await received).size;
};

const download = async (page, unit, size) => {
  const readable = page.getStream(await page.api[unit].download({ size, pieces: 4 }));
  let read = 0;
  for await (const chunk of readable) read += chunk.length;
  return read;
};

const setup = async (t, { server, page }) => {
  const { server: booted, ws } = await boot(t, server);
  const worker = workerScope(t);
  const client = await connect(t, next, ws);
  const errors = [];
  client.on('error', (error) => errors.push(error));
  const proxy = new next.WrpcClientProxy({ client, router: localRouter() });
  t.after(() => proxy.close());
  // The worker transport of 1.0 is one instance per process: its second page
  // is another process's, so the one beside it is a page of this tree.
  const pages = [];
  for (const lib of [page, page === legacy ? next : page]) {
    pages.push(await connect(t, lib, 'ws://page.test', { worker }));
  }
  for (const each of pages) {
    each.on('error', (error) => errors.push(error));
    await each.load('local');
  }
  return { client, pages, errors, server: booted };
};

const pairs = [
  ...Object.keys(RELEASES).map((name) => ({ page: name, server: 'this tree' })),
  ...['1.0', '2.0.1', '3.0.0'].map((name) => ({ page: 'this tree', server: name })),
];

describe('a shared connection between releases', () => {
  for (const { page, server } of pairs) {
    const skip = RELEASES[page] && RELEASES[server] ? false : 'a published release is not installed';

    it(`should serve a page of ${page} and the worker beside a server of ${server}`, { skip }, async (t) => {
      const { client, pages, errors } = await setup(t, { server: RELEASES[server], page: RELEASES[page] });
      const [a, b] = pages;
      assert.deepStrictEqual(await a.api.echo.say({ at: 1 }), { at: 1 });
      assert.deepStrictEqual(await b.api.local.say({ at: 2 }), { at: 2 });
      assert.deepStrictEqual(await client.api.echo.say({ at: 3 }), { at: 3 });
      // Two at once: each stream to the one that asked for it.
      const sizes = await Promise.all([download(client, 'echo', 2 * MIB), download(a, 'echo', MIB)]);
      assert.deepStrictEqual(sizes, [2 * MIB, MIB]);
      assert.strictEqual(await download(b, 'local', MIB), MIB);
      assert.strictEqual(await upload(a, 'echo', MIB), MIB);
      assert.strictEqual(await upload(b, 'local', MIB), MIB);
      for (const unit of ['echo', 'local']) {
        const { blob } = await a.api[unit].make();
        assert.deepStrictEqual(bytesOf(blob), [1, 2, 3], unit);
      }
      const heard = [];
      a.api.echo.on('poke', (data) => heard.push(['a', data]));
      client.api.echo.on('poke', (data) => heard.push(['worker', data]));
      await a.api.echo.nudge({ n: 1 });
      await a.api.echo.say(0);
      assert.deepStrictEqual(heard.sort(), [
        ['a', { n: 1 }],
        ['worker', { n: 1 }],
      ]);
      // A client of 1.0 is closed once, or throws: by the end of the test.
      if (page !== '1.0') a.close();
      assert.deepStrictEqual(await b.api.echo.say({ at: 4 }), { at: 4 });
      assert.deepStrictEqual(errors, []);
    });
  }
});
