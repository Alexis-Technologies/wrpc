'use strict';

// `createTelemetry()` — the value of the `telemetry` option of either end.
// A client takes nothing else, since its writer is a subpath's own; a server
// takes the bare options as well, as it always has.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { RpcServer, connect, defineRouter, procedure } = require('../index.js');
const { createTelemetry } = require('../src/telemetry/client.js');
const { createWorkers, WrpcClientProxy } = require('../src/worker/index.js');
const { PeerHost, WrpcPeer } = require('../src/webrtc/index.js');
const { bootServer, connectClient } = require('./helpers/server.js');
const { createMetrics } = require('./helpers/metrics.js');
const { createFakeRtc } = require('./webrtc/fake-rtc.js');
const { FakeSignalHub } = require('./webrtc/fake-signal-hub.js');

const router = () =>
  defineRouter({ math: { add: procedure({ access: 'public', handler: async (_context, { a, b }) => a + b }) } });

const named = (metrics) => metrics.map(({ descriptor }) => descriptor.name);
const refusal = { code: 'ALX_ERR_CONFIG', message: /createTelemetry\(\{ api \}\) \('@alexify\/wrpc\/telemetry'\)/ };

describe('createTelemetry', () => {
  it('should measure a server and its client by one value', async (t) => {
    const { meter, collect } = createMetrics();
    const telemetry = createTelemetry({ meter });
    const { url } = await bootServer(t, { router: router(), telemetry });
    const client = await connectClient(t, url, { telemetry });
    assert.strictEqual(await client.call('math/add', { a: 1, b: 2 }), 3);
    const names = named(await collect());
    assert.ok(names.includes('rpc.client.duration'), names.join(', '));
    assert.ok(names.includes('rpc.server.duration'), names.join(', '));
  });

  it('should make a writer of its own for every client', () => {
    const telemetry = createTelemetry({ meter: createMetrics().meter });
    assert.notStrictEqual(telemetry.client(), telemetry.client());
    assert.ok(Object.isFrozen(telemetry));
  });

  it('should be refused as bare options by a client, and by whoever makes clients', async () => {
    const telemetry = { meter: createMetrics().meter };
    await assert.rejects(connect('ws://127.0.0.1:1', { telemetry }), refusal);
    const fake = createFakeRtc();
    const options = { signaler: new FakeSignalHub().signaler('a'), rtc: fake.adapter, logger: false };
    assert.throws(() => new WrpcPeer({ ...options, client: { telemetry } }), refusal);
    fake.world.close();
    assert.throws(() => new WrpcClientProxy({ telemetry }), refusal);
  });

  it('should be nothing at all where it is left out', async (t) => {
    const { url } = await bootServer(t, { router: router() });
    for (const telemetry of [undefined, null, false]) {
      const client = await connectClient(t, url, { telemetry });
      assert.strictEqual(await client.call('math/add', { a: 1, b: 2 }), 3);
    }
  });

  // Every host that reads the option: what it writes is the same either way.
  const hosts = {
    RpcServer: (telemetry) => new RpcServer({ router: router(), logger: false, sse: false, telemetry }).otel.enabled,
    PeerHost: (telemetry) => new PeerHost({ router: router(), logger: false, telemetry }).otel.enabled,
  };
  for (const [name, isMeasured] of Object.entries(hosts)) {
    it(`should mean to a ${name} what the bare options do`, () => {
      const { meter } = createMetrics();
      assert.strictEqual(isMeasured({ meter }), true);
      assert.strictEqual(isMeasured(createTelemetry({ meter })), true);
      assert.strictEqual(isMeasured(createTelemetry({})), false);
      assert.strictEqual(isMeasured(null), false);
    });
  }

  it('should mean to a group of threads what the bare options do', async (t) => {
    const made = async (wrap) => {
      const { meter } = createMetrics();
      const counters = [];
      const spy = {
        createCounter: (name, options) => counters.push(name) && meter.createCounter(name, options),
        createHistogram: (name, options) => meter.createHistogram(name, options),
        createUpDownCounter: (name, options) => meter.createUpDownCounter(name, options),
      };
      const file = require.resolve('./worker/fixtures/jobs.js');
      const workers = createWorkers({ cpu: { file, size: 1 } }, { logger: false, telemetry: wrap({ meter: spy }) });
      t.after(() => workers.close());
      return counters;
    };
    const bare = await made((options) => options);
    assert.ok(bare.includes('wrpc.worker.deaths'));
    assert.deepStrictEqual(await made(createTelemetry), bare);
  });
});
