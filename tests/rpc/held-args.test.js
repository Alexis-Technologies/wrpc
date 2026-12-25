'use strict';

// What a call that is over leaves in memory (since 4.0): a watch or a room of
// it keeps its context for as long as it lasts, and with it the args a right
// is asked again with — not the payload they came in, not the result, and no
// more bytes a connection than `maxHeldArgs`.

const vm = require('node:vm');
const v8 = require('node:v8');
const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { weightOf } = require('../../src/rpc/memberships.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { optional } = require('../adapters/boots.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const fastify = optional('fastify');
v8.setFlagsFromString('--expose-gc');
const collect = vm.runInNewContext('gc');

const bearer = { headers: { authorization: 'Bearer t' } };
const sessions = () => {
  const store = new RemoteStore();
  store.rows.set('t', { id: 'u1' });
  return { store, transport: bearerTransport() };
};

const hosts = {
  Server: async (t, options) => {
    const { server, url } = await bootServer(t, options);
    return { rpc: server.rpc, url };
  },
  fastify: async (t, options) => {
    const app = fastify();
    t.after(() => app.close());
    await app.register(wrpcFastify, { logger: false, ...options });
    await app.listen({ port: 0, host: '127.0.0.1' });
    return { rpc: app.wrpc, url: `ws://127.0.0.1:${app.server.address().port}${app.wrpc.basePath}` };
  },
};

const isGone = async (ref) => {
  for (let i = 0; i < 20 && ref.deref() !== undefined; i++) {
    await timers.setTimeout(5);
    collect();
  }
  return ref.deref() === undefined;
};

describe('a call that is over, kept by what it left', () => {
  const leaves = {
    'a watch': (context) => void context.watch(),
    'a room': (context) => void context.join('r'),
  };
  for (const [host, open] of Object.entries(hosts)) {
    for (const [what, leave] of Object.entries(leaves)) {
      for (const right of [false, true]) {
        const skip = host === 'fastify' && !fastify ? 'fastify unavailable' : false;
        const title = `should keep ${right ? 'its args alone' : 'nothing of it'} for ${what}, on ${host}`;
        it(title, { skip }, async (t) => {
          const refs = {};
          const handler = async (context, args) => {
            // What its request says of it is read here, as an application would.
            assert.deepEqual(context.request?.body ?? args, args);
            leave(context);
            const result = { big: 'x'.repeat(100) };
            refs.args = new WeakRef(args);
            refs.result = new WeakRef(result);
            return result;
          };
          const looks = [];
          const authorize = (_context, _principal, _authz, args) => looks.push(args) > 0;
          const seen = [];
          const { rpc, url } = await open(t, {
            router: defineRouter({ p: { call: procedure({ handler }) } }),
            sessions: sessions(),
            // With a hook the invocation has the result as well.
            hooks: { onResponse: async (_context, _head, extra) => void seen.push(extra.result.big.length) },
            auth: right ? { authorize } : {},
          });
          const client = await connectClient(t, url, bearer);
          await client.call('p/call', { org: 'o1' });
          await waitFor(() => seen.length === 1);
          assert.deepEqual(seen, [100], 'the hook read the result');
          looks.length = 0;
          assert.equal(await isGone(refs.result), true, 'the result');
          assert.equal(await isGone(refs.args), !right, 'the args');
          await rpc.recheck({ subject: 'u1' });
          assert.deepEqual(looks, right ? [{ org: 'o1' }] : []);
        });
      }
    }
  }
});

describe('maxHeldArgs', () => {
  const boot = async (t, options = {}, auth = { authorize: () => true }) => {
    const units = {
      p: {
        enter: procedure({ handler: async (context, { rooms }) => rooms.map((room) => context.join(room)) }),
        leave: procedure({ handler: async (context, { room }) => context.client.leave(room) }),
        watch: procedure({
          handler: async (context) => {
            const { release } = context.watch();
            context.client.data.release = release;
          },
        }),
      },
    };
    const booted = await bootServer(t, { router: defineRouter(units), sessions: sessions(), auth, ...options });
    const client = await connectClient(t, booted.url, bearer);
    const call = (method, args) => client.call(`p/${method}`, args).catch(({ code }) => code);
    return { ...booted, call };
  };
  const junk = (size) => 'x'.repeat(size);

  it('should refuse the room and the watch that would go past it, and give back with the last of a call', async (t) => {
    const { server, call } = await boot(t, { maxHeldArgs: 1000 });
    const [connection] = server.rpc.clients;
    assert.deepEqual(await call('enter', { rooms: ['a', 'b'], junk: junk(600) }), [true, true]);
    assert.equal(await call('enter', { rooms: ['c'], junk: junk(600) }), 429);
    assert.equal(await call('watch', { junk: junk(600) }), 429);
    assert.equal(server.rpc.rooms.count('c'), 0);
    // Both rooms are one call's, counted once; the first one left frees nothing.
    await call('leave', { room: 'a' });
    assert.equal(await call('watch', { junk: junk(600) }), 429);
    await call('leave', { room: 'b' });
    assert.equal(await call('watch', { junk: junk(600) }), undefined);
    connection.data.release();
    connection.data.release();
    assert.deepEqual(await call('enter', { rooms: ['c'], junk: junk(600) }), [true]);
    // A room entered again is the last call's: the place of the one before.
    assert.deepEqual(await call('enter', { rooms: ['d'] }), [true]);
    assert.equal(await call('enter', { rooms: ['e'], junk: junk(600) }), 429);
  });

  it('should count nothing where no right is asked, and nothing under Infinity', async (t) => {
    const free = await boot(t, { maxHeldArgs: 0 }, {});
    assert.deepEqual(await free.call('enter', { rooms: ['a'], junk: junk(5000) }), [true]);
    const open = await boot(t, { maxHeldArgs: Infinity });
    assert.deepEqual(await open.call('enter', { rooms: ['a'], junk: junk(5_000_000) }), [true]);
  });

  it('should hold hundreds of rooms by name under the default', async (t) => {
    const { server, call } = await boot(t);
    for (let i = 0; i < 250; i++) assert.deepEqual(await call('enter', { rooms: [`organization:${i}`] }), [true]);
    assert.equal([...server.rpc.clients][0].rooms.size, 250);
  });

  it('should refuse a limit that is none', () => {
    for (const maxHeldArgs of ['1mb', -1, NaN, null]) {
      assert.throws(() => new (require('../../index.js').RpcServer)({ router: defineRouter({}), maxHeldArgs }), {
        code: 'ALX_ERR_CONFIG',
      });
    }
  });
});

describe('weightOf', () => {
  it('should count strings, bytes and what holds them, and stop past the limit', () => {
    assert.equal(weightOf(undefined, 100), 0);
    assert.equal(weightOf(7, 100), 0);
    assert.equal(weightOf('abcd', 100), 4);
    assert.equal(weightOf(new Uint8Array(50), 100), 66);
    assert.equal(weightOf({ ab: 'cd', list: [1, 'xyz'] }, 1000), 16 + 2 + 2 + 4 + 16 + 1 + 1 + 3);
    let reads = 0;
    const costly = Array.from({ length: 1000 }, () => ({
      get big() {
        reads++;
        return 'x'.repeat(100);
      },
    }));
    assert.ok(weightOf(costly, 50) > 50);
    assert.ok(reads < 5, `${reads} read past the limit`);
  });

  it('should end on what holds itself', () => {
    const cyclic = { name: 'x' };
    cyclic.self = cyclic;
    assert.ok(weightOf(cyclic, 1000) > 1000);
  });
});
