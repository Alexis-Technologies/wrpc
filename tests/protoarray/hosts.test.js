'use strict';

// The protoarray codec on every way of standing wRPC up — the Server over
// either engine, the fastify plugin over either backend, express — over
// its WebSocket (each host's engine selects through the server's
// selectProtocol) and its packet-mode HTTP (fastify parses the codec's
// body type as bytes, like an attachments frame).

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient } = require('../../index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { buildBoots } = require('../adapters/boots.js');
const { router } = require('../adapters/spec.js');

describe('the protoarray codec on every host', () => {
  for (const entry of buildBoots()) {
    for (const form of ['text', 'binary']) {
      it(
        `should be negotiated over ${entry.name}, ${form} form, on ws and on http`,
        { skip: entry.skip },
        async (t) => {
          const instance = await entry.boot({ router, codec: protoarrayCodec({ forms: [form] }) });
          t.after(() => instance.close());
          for (const scheme of ['ws', 'http']) {
            const client = await WrpcClient.connect(`${scheme}://127.0.0.1:${instance.port}/api`, {
              codec: protoarrayCodec(),
              heartbeat: false,
              reconnect: false,
            });
            t.after(() => void client.close());
            await client.load('test');
            assert.equal(await client.api.test.hello({ name: 'Ada' }), 'Hello, Ada');
            assert.equal(await client.api.test.hello({ name: 'Bo' }), 'Hello, Bo');
            assert.equal(client.codec?.form, form, `${scheme}: the codec was agreed on`);
          }
        },
      );
    }
  }
});
