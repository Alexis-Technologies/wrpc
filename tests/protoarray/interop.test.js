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
  }
});
