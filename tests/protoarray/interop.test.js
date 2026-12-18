'use strict';

// The codec against the published releases: a peer that knows no codec
// offers no token and selects none, so either way the connection speaks the
// JSON it always did — on a WebSocket, which negotiates on its subprotocol,
// and on packet-mode HTTP, where an older server says no `wrpc-codec`.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { next, legacy, previous, last, boot, connect } = require('../interop/peers.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');

const RELEASES = [
  ['1.0', legacy],
  ['2.0.1', previous],
  ['3.0.0', last],
];

describe('the protoarray codec against a published release', () => {
  for (const [version, lib] of RELEASES) {
    const skip = lib ? false : `wrpc ${version} is not installed`;

    it(`should serve a ${version} client in JSON from a server with the codec`, { skip }, async (t) => {
      const { server, ws } = await boot(t, next, { codec: protoarrayCodec() });
      const client = await connect(t, lib, ws);
      assert.deepEqual(await client.api.echo.say({ a: 1, text: 'hi' }), { a: 1, text: 'hi' });
      const poke = new Promise((resolve) => client.api.echo.on('poke', resolve));
      await client.api.echo.nudge({ n: 2 });
      assert.deepEqual(await poke, { n: 2 });
      const [peer] = server.rpc.clients;
      assert.equal(peer.codec, null);
    });

    it(`should speak JSON to a ${version} server from a client with the codec`, { skip }, async (t) => {
      const { ws } = await boot(t, lib);
      const client = await connect(t, next, ws, { codec: protoarrayCodec() });
      assert.deepEqual(await client.api.echo.say({ a: 1 }), { a: 1 });
      const poke = new Promise((resolve) => client.api.echo.on('poke', resolve));
      await client.api.echo.nudge({ n: 2 });
      assert.deepEqual(await poke, { n: 2 });
    });

    // Behind ONE address with instances that run the codec: a body written
    // with it reaches the release, which reads no call out of it and says so
    // by answers that name none — the same packets then go once more, as JSON.
    for (const form of ['text', 'binary']) {
      it(`should send a ${form} codec body again as JSON to a ${version} server it reached`, { skip }, async (t) => {
        const coded = await boot(t, next, { codec: protoarrayCodec() });
        const release = await boot(t, lib);
        let target = coded.http;
        let requests = 0;
        const fetch = (url, init) => {
          requests++;
          return globalThis.fetch(url.replace(coded.http, target), init);
        };
        const client = await connect(t, next, coded.http, { codec: protoarrayCodec({ forms: [form] }), fetch });
        assert.deepEqual(await client.api.echo.say({ a: 1 }), { a: 1 });
        assert.equal(client.codec.form, form);
        target = release.http;
        requests = 0;
        assert.deepEqual(await client.api.echo.say({ a: 2 }), { a: 2 });
        assert.equal(requests, 2, 'the codec body, and the same call once more');
        assert.equal(client.codec, null);
      });
    }

    it(`should speak JSON over SSE to a ${version} server from a client with the codec`, { skip }, async (t) => {
      require('../../src/sse/index.js');
      const { http } = await boot(t, lib);
      const client = await connect(t, next, http, { codec: protoarrayCodec(), transport: 'sse' });
      assert.deepEqual(await client.api.echo.say({ a: 1 }), { a: 1 });
      assert.equal(client.codec, null);
    });

    it(`should serve a ${version} client over HTTP in JSON from a server with the codec`, { skip }, async (t) => {
      const { http } = await boot(t, next, { codec: protoarrayCodec() });
      const client = await connect(t, lib, http);
      assert.deepEqual(await client.api.echo.say({ a: 1, text: 'hi' }), { a: 1, text: 'hi' });
    });
  }
});
