'use strict';

// A stream an endpoint answers is wRPC's from the moment the handler
// returned it: sent, or closed. One nobody closed kept its descriptor for
// good — and a caller that hangs up early needs no credential.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { createReadStream } = require('node:fs');
const http = require('node:http');
const { Readable } = require('node:stream');
const timers = require('node:timers/promises');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { optional, requireUws } = require('./boots.js');

const uws = requireUws();
const fastify = optional('fastify');
const fastifyUws = optional('fastify-uws');
const noFastify = fastify ? false : 'fastify unavailable';
const noUws = fastify && fastifyUws && uws ? false : 'fastify-uws / uWebSockets.js unavailable';

// The streams handed out, and a way to ask that each came to its end.
const source = () => {
  const made = [];
  const file = () => {
    const stream = createReadStream(__filename);
    made.push(stream);
    return stream;
  };
  const closed = (count) =>
    waitFor(() => made.length === count && made.every((stream) => stream.closed), `${made.length} streams, some open`);
  return { made, file, closed };
};
const boot = async (t, units, { onUws = false } = {}) => {
  const app = fastify({ logger: false, ...(onUws ? { serverFactory: fastifyUws.serverFactory } : {}) });
  t.after(() => app.close());
  await app.register(wrpcFastify, { logger: false, router: defineRouter({ files: units }) });
  await app.listen({ host: '127.0.0.1', port: 0 });
  return app.server.address().port;
};
const endpoint = (name, options) =>
  procedure({ access: 'public', http: { method: 'GET', path: `/${name}` }, ...options });
const get = async (port, path) => {
  const res = await fetch(`http://127.0.0.1:${port}/api/${path}`);
  return { status: res.status, text: await res.text() };
};
// Asks, and leaves once `reached` says the handler has it: after so many
// milliseconds, on a busy machine, the request was not even there.
const hangUp = async (port, path, reached) => {
  const request = http.get({ host: '127.0.0.1', port, path: `/api/${path}`, agent: false });
  const over = new Promise((resolve) => request.on('error', () => resolve()));
  await reached;
  request.destroy();
  await over;
};

describe('a stream an endpoint answers', () => {
  for (const [backend, skip] of [
    ['node', noFastify],
    ['uws', noUws],
  ]) {
    const onUws = backend === 'uws';

    it(`should be closed where its caller hung up before it, over ${backend}`, { skip }, async (t) => {
      const { made, file, closed } = source();
      let arrived = 0;
      const all = Promise.withResolvers();
      const late = async (context) => {
        const left = new Promise((resolve) => context.signal.addEventListener('abort', resolve, { once: true }));
        if (++arrived === 3) all.resolve();
        await left;
        return file();
      };
      const port = await boot(t, { late: endpoint('late', { handler: late }) }, { onUws });
      await Promise.all([1, 2, 3].map(() => hangUp(port, 'late', all.promise)));
      await waitFor(() => made.length === 3);
      await closed(3);
    });

    it(`should be closed where something else is the answer, over ${backend}`, { skip }, async (t) => {
      const { file, closed } = source();
      const thrown = async () => {
        throw new WrpcError('No', { code: 500 });
      };
      const handler = async () => file();
      const port = await boot(
        t,
        {
          slow: endpoint('slow', { timeout: 20, handler: async () => timers.setTimeout(80).then(file) }),
          shaped: endpoint('shaped', { preSerialization: async () => 'text', handler }),
          unshaped: endpoint('unshaped', { preSerialization: thrown, handler }),
          sent: endpoint('sent', { onSend: async () => 'text', handler }),
          unsent: endpoint('unsent', {
            onSend: async (_context, head) => (head.error ? undefined : thrown()),
            handler,
          }),
          empty: endpoint('empty', { http: { method: 'GET', path: '/empty', status: 204 }, handler }),
          whole: endpoint('whole', { handler }),
        },
        { onUws },
      );
      const statuses = {};
      for (const name of ['slow', 'shaped', 'unshaped', 'sent', 'unsent', 'empty', 'whole']) {
        statuses[name] = (await get(port, name)).status;
      }
      assert.deepEqual(statuses, {
        slow: 408,
        shaped: 200,
        unshaped: 500,
        sent: 200,
        unsent: 500,
        empty: 204,
        whole: 200,
      });
      await closed(7);
    });
  }

  it('should be closed and refused where no carrier sends one: a packet, a host of the core', async (t) => {
    const { file, closed } = source();
    const web = [];
    const router = defineRouter({
      files: {
        read: endpoint('read', { handler: async () => file() }),
        // Of the web: a stream, and a fetch Response around one.
        pull: endpoint('pull', {
          handler: async () => new ReadableStream({ cancel: () => void web.push('stream') }),
        }),
        response: endpoint('response', {
          handler: async () => new Response(new ReadableStream({ cancel: () => void web.push('response') })),
        }),
      },
    });
    const { url, port } = await bootServer(t, { router, logger: false });
    const client = await connectClient(t, url);
    await assert.rejects(client.call('files/read', {}), { code: 501 });
    assert.equal((await get(port, 'read')).status, 501);
    await closed(2);
    assert.equal((await get(port, 'pull')).status, 501);
    assert.equal((await get(port, 'response')).status, 501);
    await waitFor(() => web.length === 2);
  });

  it('should let the error of a stream it closed go', { skip: noFastify }, async (t) => {
    const broken = () => new Readable({ read() {}, destroy: (_error, done) => done(new Error('the disk is gone')) });
    const port = await boot(t, {
      gone: endpoint('gone', { onSend: async () => 'text', handler: async () => broken() }),
    });
    assert.deepEqual(await get(port, 'gone'), { status: 200, text: 'text' });
    await timers.setTimeout(20);
  });
});
