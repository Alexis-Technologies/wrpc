'use strict';

// What an operator sees of hooks that fail: a counter each, and a line that a
// peer cannot repeat at the speed it sends.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure } = require('../../index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { createMetrics, point } = require('../helpers/metrics.js');
const { recorder } = require('../helpers/recorder.js');

const PUBLIC = Object.freeze({ access: 'public' });
const never = () => new Promise(() => {});
const boot = async (t, router, options) => {
  const metrics = createMetrics();
  t.after(() => metrics.provider.shutdown());
  const log = recorder();
  const telemetry = { meter: metrics.meter };
  const booted = await bootServer(t, { router, logger: log.writer, telemetry, ...options });
  return { ...booted, log, metrics };
};
const failures = async (metrics, phase, reason) => {
  const match = (at) => at['wrpc.hook.phase'] === phase && at['wrpc.hook.reason'] === reason;
  return point(await metrics.collect(), 'wrpc.server.hooks.failures', match)?.value;
};

describe('hooks that fail, as an operator sees them', () => {
  it('should be counted by phase and reason, and said once however often a peer drives them', async (t) => {
    const broken = async () => {
      throw new Error('the metrics are down');
    };
    const hooks = { onResponse: broken, onError: never };
    const { url, log, metrics } = await boot(t, defineRouter({}), { hooks, observerTimeout: 5 });
    const client = await connectClient(t, url);
    const unknown = Array.from({ length: 20 }, (_, i) => client.call(`no/such${i}`, {}).catch(() => {}));
    await Promise.all(unknown);
    await waitFor(() => log.all('hook.error').length === 20);
    assert.equal(await failures(metrics, 'onResponse', 'error'), 20);
    assert.equal(await failures(metrics, 'onError', 'stalled'), 20);
    for (const event of ['hook.error', 'hook.stalled']) {
      const levels = log.all(event).map(({ level }) => level);
      assert.deepEqual(levels, ['warn', ...Array.from({ length: 19 }, () => 'debug')], event);
    }
  });

  it("should be nobody's rejection where the logger that says it throws too", async (t) => {
    const broken = async () => {
      throw new Error('the metrics are down');
    };
    const logger = { child: () => logger, debug() {}, info() {}, error() {} };
    logger.warn = ({ event }) => {
      if (event.startsWith('hook.')) throw new Error('and so is the log');
    };
    const router = defineRouter({
      u: {
        ok: procedure({ ...PUBLIC, onResponse: broken, handler: async () => 1 }),
        fails: procedure({ ...PUBLIC, onTimeout: never, onError: broken, timeout: 5, handler: never }),
      },
    });
    const { url } = await bootServer(t, { router, logger, observerTimeout: 5 });
    const client = await connectClient(t, url);
    assert.equal(await client.call('u/ok', {}), 1);
    await assert.rejects(client.call('u/fails', {}), { code: 408 });
    assert.equal(await client.call('u/ok', {}), 1);
    // node:test fails a file for a rejection nobody took.
    await timers.setTimeout(20);
  });

  it('should count the events that found no room, and the packets a host with RPC off refused', async (t) => {
    let on = true;
    const router = defineRouter({
      u: { on: { a: procedure({ ...PUBLIC, onRequest: never, handler: async () => {} }) } },
    });
    const { url, server, metrics } = await boot(t, router, { eventOrder: { limit: 1 }, acceptRpc: () => on });
    const client = await connectClient(t, url);
    client.on('error', () => {});
    for (let i = 0; i < 5; i++) client.sendEvent('u/a', {});
    const [connected] = server.rpc.clients;
    await waitFor(() => connected.eventsDropped === 3);
    assert.equal(point(await metrics.collect(), 'wrpc.server.events.dropped').value, 3);
    on = false;
    await assert.rejects(client.call('u/none', {}), { code: 503 });
    const refused = (at) => at['wrpc.status'] === 'error' && at['rpc.wrpc.status_code'] === 503;
    assert.equal(point(await metrics.collect(), 'wrpc.server.calls', refused)?.value, 1);
  });
});
