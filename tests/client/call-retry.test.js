'use strict';

// `retry: false` on a call: the client's policy is one for everything it
// asks, and a call whose caller must hear of the refusal is left out of it.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, ClientWsTransport, ClientHttpTransport } = require('../../index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const PUBLIC = Object.freeze({ access: 'public' });
const ENDLESS = Object.freeze({ attempts: Infinity, on: [503], minDelay: 1, maxDelay: 2, jitter: false });
const coded = (code) => Object.assign(new Error('Busy'), { code, expose: true });

// A procedure that is refused with each code of `codes` in turn, then with
// `always`, and answers how often it was asked.
const boot = async (t) => {
  const state = { asked: 0, codes: [], always: 0, refreshes: 0 };
  const router = defineRouter({
    items: {
      push: procedure({
        ...PUBLIC,
        http: { method: 'POST', path: '/items' },
        handler: async () => {
          state.asked++;
          const code = state.codes.shift() ?? state.always;
          if (code) throw coded(code);
          return state.asked;
        },
      }),
    },
    auth: {
      refresh: procedure({
        ...PUBLIC,
        handler: async () => {
          state.refreshes++;
          throw coded(503);
        },
      }),
    },
  });
  const { url, origin } = await bootServer(t, { router });
  const dial = async (transport, options = {}) => {
    const settings = { logger: false, retry: ENDLESS, transport, ...options };
    const client = await connectClient(t, transport === ClientWsTransport ? url : `${origin}/api`, settings);
    client.use({ items: { push: { http: { method: 'POST', path: '/items' } } } });
    return client;
  };
  return { state, dial };
};

const WAYS = {
  'client.call()': (client, options) => client.call('items/push', {}, options),
  'client.api': (client, options) => client.api.items.push({}, options),
  'withMeta()': (client, options) => client.api.items.push.withMeta({ source: 'test' })({}, options),
};

describe('client: a call with retry: false', () => {
  // Over http the last two go to the endpoint, a request of their own.
  for (const transport of [ClientWsTransport, ClientHttpTransport]) {
    for (const way of Object.keys(WAYS)) {
      it(`should hear of the refusal at once, by ${way} over ${transport.kind}`, async (t) => {
        const { state, dial } = await boot(t);
        const client = await dial(transport);
        const push = WAYS[way];
        state.always = 503;
        await assert.rejects(push(client, { retry: false }), { code: 503 });
        await timers.setTimeout(30);
        assert.equal(state.asked, 1);
        // The policy holds for every other call of the client.
        state.always = 0;
        state.codes = [503, 503];
        assert.equal(await push(client, {}), 4);
      });
    }

    it(`should still be asked again behind a refresh, over ${transport.kind}`, async (t) => {
      const { state, dial } = await boot(t);
      let refreshes = 0;
      const client = await dial(transport, { refresh: async () => void refreshes++ });
      state.codes = [401];
      assert.equal(await client.api.items.push({}, { retry: false }), 2);
      // And once: what the second try is refused with is its answer.
      state.codes = [401, 503];
      await assert.rejects(client.api.items.push({}, { retry: false }), { code: 503 });
      assert.deepEqual([refreshes, state.asked], [2, 4]);
    });
  }

  it('should end with the run of the refresh that made it', async (t) => {
    const { state, dial } = await boot(t);
    const handler = (client) => client.call('auth/refresh', {}, { retry: false });
    const client = await dial(ClientWsTransport, { refresh: { retry: false, cooldown: 0, handler } });
    const failed = [];
    client.on('refresh-failed', ({ error }) => void failed.push(error.code));
    state.codes = [401];
    await assert.rejects(client.call('items/push'), { code: 401 });
    await waitFor(() => failed.length === 1, 'the run never failed');
    await timers.setTimeout(30);
    assert.deepEqual([failed, state.refreshes], [[503], 1]);
  });
});
