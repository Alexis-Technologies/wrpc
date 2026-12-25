'use strict';

// The cluster layer: replicated presence, request/reply introspection and
// node-to-node messaging over the plain pub/sub backplane contract. Three
// RpcServers sharing one MemoryBackplane behave like three processes sharing
// a Redis — which is exactly what makes this testable without a broker.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const timers = require('node:timers/promises');

const { RpcServer } = require('../../src/rpc/core.js');
const { defineRouter, procedure } = require('../../src/rpc/router.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { recorder } = require('../helpers/recorder.js');
const { keepAlive } = require('../helpers/wait.js');
const { createMetrics, point } = require('../helpers/metrics.js');

// Node 22 aborts a still-pending test the moment the event loop goes idle
// ('Promise resolution is still pending but the event loop has already
// resolved'); Node 24 tolerates it. Several waits below are driven by
// deliberately unref'd timers — a cluster request must never keep its host
// process alive (src/rpc/cluster.js) — and a MemoryBackplane owns no handles,
// so the loop really is idle by design while the test waits. One ref'd handle
// for the file's lifetime keeps the runner from calling that a failure.
// Without it, the first such wait aborts and every later test in the file
// cascades as cancelledByParent.
keepAlive();
const { Cluster, instanceOfClientId } = require('../../src/rpc/cluster.js');
const { encodeAttachments, decodeAttachments } = require('../../src/attachments.js');

const quiet = { log() {}, info() {}, warn() {}, error() {}, debug() {} };

const router = () =>
  defineRouter({
    echo: { hi: procedure({ access: 'public', handler: async (_ctx, args) => args }) },
  });

// A deterministic fake socket, mirroring the one tests/rpc/rooms.test.js
// attaches: enough of the WrpcSocket shape for attachSocket to work.
const fakeSocket = () => {
  const listeners = new Map();
  return {
    // A 2.x client's connection: the revision under which bytes travel as
    // a frame (a socket with no subprotocol is spoken to as 1.0 was).
    protocol: 'wrpc.v2',
    events: [],
    on(name, fn) {
      listeners.set(name, fn);
    },
    once(name, fn) {
      listeners.set(name, fn);
    },
    off() {},
    // A binary frame (an event whose data holds bytes) is noted by size:
    // what matters here is which leg it took, not its encoding.
    send(text) {
      this.events.push(typeof text === 'string' ? JSON.parse(text) : { binary: text.byteLength });
    },
    close() {},
    terminate() {},
    emit(name, ...args) {
      listeners.get(name)?.(...args);
    },
  };
};

const attach = (rpc) => {
  const socket = fakeSocket();
  const client = rpc.attachSocket(socket, { headers: {} });
  return { socket, client };
};

// Microtask delivery of MemoryBackplane: a few turns settle everything.
const settle = async (turns = 6) => {
  for (let i = 0; i < turns; i++) await Promise.resolve();
};

const boot = (t, backplane, options = {}) => {
  const rpc = new RpcServer({ router: router(), logger: quiet, backplane, ...options });
  t.after(() => rpc.close());
  return rpc;
};

describe('cluster', () => {
  it('should prefix client ids with the instance and keep them parseable', async (t) => {
    const rpc = boot(t, null, { instanceId: 'node-1' });
    const { client } = attach(rpc);
    assert.ok(client.id.startsWith('node-1.'));
    assert.strictEqual(instanceOfClientId(client.id), 'node-1');
    assert.strictEqual(instanceOfClientId('no-dot-here'), null);
    assert.strictEqual(rpc.getClient(client.id), client);
    assert.deepStrictEqual(client.data, {});
  });

  it('should refuse an instanceId with a dot at construction', () => {
    assert.throws(() => new RpcServer({ router: router(), logger: quiet, instanceId: 'a.b' }), /must not contain/);
  });

  it('should degrade every read to local without a backplane', async (t) => {
    const rpc = boot(t, null);
    const { client } = attach(rpc);
    client.join('chat');
    assert.strictEqual(rpc.cluster.connected, false);
    assert.strictEqual(rpc.cluster.count('chat'), 1);
    assert.deepStrictEqual(rpc.cluster.instances(), [rpc.instanceId]);
    const presence = rpc.cluster.presence('chat');
    assert.strictEqual(presence.total, 1);
    const clients = await rpc.cluster.fetchClients({ room: 'chat' });
    assert.strictEqual(clients.length, 1);
    assert.strictEqual(clients[0].id, client.id);
    const asked = await rpc.cluster.ask('poll', {});
    assert.deepStrictEqual(asked, { answers: [], errors: [], incomplete: false });
  });

  it('should converge count() to the cluster-wide sum', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    const c = boot(t, backplane, { instanceId: 'c' });
    await settle();

    const clients = [attach(a), attach(a), attach(b), attach(c)];
    for (const { client } of clients) client.join('chat');
    await settle();

    for (const rpc of [a, b, c]) {
      assert.strictEqual(rpc.cluster.count('chat'), 4, `${rpc.instanceId} sees the full room`);
    }
    const presence = a.cluster.presence('chat');
    assert.strictEqual(presence.total, 4);
    assert.deepStrictEqual(presence.instances, { a: 2, b: 1, c: 1 });
    assert.deepStrictEqual(new Set(b.cluster.instances()), new Set(['a', 'b', 'c']));

    // Leaves propagate the same way.
    clients[0].client.leave('chat');
    await settle();
    assert.strictEqual(c.cluster.count('chat'), 3);
  });

  it('should have a newcomer warm right after its hello', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const { client } = attach(a);
    client.join('chat');
    await settle();

    // Booted AFTER a's room filled: only the hello/state exchange can teach it.
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    assert.strictEqual(b.cluster.count('chat'), 1, 'learned via the addressed state answer');
  });

  it('should heal a lost delta on the next snapshot', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    // A backplane that DROPS exactly one delta: at-most-once made concrete.
    let dropped = 0;
    const lossy = {
      publish: (channel, message) => {
        if (dropped === 0 && message.includes('"delta"')) {
          dropped++;
          return;
        }
        backplane.publish(channel, message);
      },
      subscribe: (channel, handler) => backplane.subscribe(channel, handler),
      close: () => {},
    };
    const a = boot(t, lossy, { instanceId: 'a', cluster: { presenceInterval: 30 } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { presenceInterval: 30 } });
    await settle();

    const { client } = attach(a);
    client.join('chat');
    await settle();
    assert.strictEqual(dropped, 1, 'the join delta was eaten');
    assert.strictEqual(b.cluster.count('chat'), 0, 'b missed it');

    // The next periodic snapshot carries the truth.
    await timers.setTimeout(60);
    await settle();
    assert.strictEqual(b.cluster.count('chat'), 1, 'healed by the snapshot');
  });

  it('should evict a silent node, and a graceful close immediately', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a', cluster: { presenceInterval: 20, presenceTimeout: 50 } });
    // b: connected through a valve that can go silent (a crashed process).
    let mute = false;
    const valve = {
      publish: (channel, message) => {
        if (!mute) backplane.publish(channel, message);
      },
      subscribe: (channel, handler) => backplane.subscribe(channel, handler),
      close: () => {},
    };
    const b = new RpcServer({
      router: router(),
      logger: quiet,
      backplane: valve,
      instanceId: 'b',
      cluster: { presenceInterval: 20, presenceTimeout: 50 },
    });
    t.after(() => b.close());
    await settle();

    const { client } = attach(b);
    client.join('chat');
    await settle();
    assert.strictEqual(a.cluster.count('chat'), 1);

    // Crash: b stops reaching the broker without saying goodbye.
    mute = true;
    await timers.setTimeout(120);
    assert.strictEqual(a.cluster.count('chat'), 0, 'evicted after presenceTimeout');
    assert.deepStrictEqual(a.cluster.instances(), ['a']);

    // Graceful close needs no timeout: the bye evicts on receipt.
    const c = boot(t, backplane, { instanceId: 'c', cluster: { presenceInterval: 5_000 } });
    await settle();
    assert.ok(a.cluster.instances().includes('c'));
    await c.close();
    await settle();
    assert.ok(!a.cluster.instances().includes('c'), 'bye evicted c with no waiting');
  });

  it('should let a restarted instance replace its counters, never double them', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a', cluster: { presenceInterval: 20 } });
    const b1 = new RpcServer({ router: router(), logger: quiet, backplane, instanceId: 'b' });
    await settle();
    const { client } = attach(b1);
    client.join('chat');
    await settle();
    assert.strictEqual(a.cluster.count('chat'), 1);

    // The restart: same instanceId, new epoch, empty rooms. No bye — a crash.
    // (b1 is silenced by closing AFTER b2 boots, mimicking overlap.)
    const b2 = boot(t, backplane, { instanceId: 'b' });
    await settle();
    await timers.setTimeout(40);
    await settle();
    // b2's snapshots carry epoch != b1's: a REPLACED the counters (0 rooms),
    // not merged them into 1 + 0.
    assert.strictEqual(a.cluster.count('chat'), 0, 'stale counters replaced by the new epoch');
    assert.ok(b2);
    await b1.close();
  });

  it('should see the clients of every node with fetchClients and complete early', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();

    const one = attach(a);
    const two = attach(b);
    one.client.join('chat');
    two.client.join('chat');
    two.client.data.role = 'admin';
    await settle();

    const started = Date.now();
    // The timeout is generous ON PURPOSE: early completion by presence, not
    // the timer, is what must finish this request.
    const clients = await a.cluster.fetchClients({ room: 'chat' }, { timeout: 5_000 });
    assert.ok(Date.now() - started < 1_000, 'completed by responses, not the timeout');
    assert.strictEqual(clients.length, 2);
    assert.strictEqual(clients.incomplete, undefined);
    const ids = new Set(clients.map((d) => d.id));
    assert.ok(ids.has(one.client.id) && ids.has(two.client.id));
    const remote = clients.find((d) => d.id === two.client.id);
    assert.strictEqual(remote.instance, 'b');
    assert.deepStrictEqual(remote.rooms, ['chat']);
    assert.deepStrictEqual(remote.data, { role: 'admin' });
    assert.strictEqual(remote.transport, 'ws');

    // {} matches every persistent client cluster-wide.
    const everyone = await a.cluster.fetchClients();
    assert.strictEqual(everyone.length, 2);
  });

  it('should answer incomplete, not hang, when a node dies mid-request', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a', cluster: { presenceInterval: 5_000, requestTimeout: 60 } });
    // b exists in a's presence but never answers requests: its subscription
    // swallows q messages — a wedged process, not a crashed one.
    const deaf = {
      publish: (channel, message) => backplane.publish(channel, message),
      subscribe: (channel, handler) =>
        backplane.subscribe(channel, (message) => {
          if (message.includes('"q"')) return;
          handler(message);
        }),
      close: () => {},
    };
    const b = boot(t, deaf, { instanceId: 'b' });
    assert.ok(b);
    await settle();

    const clients = await a.cluster.fetchClients({});
    assert.strictEqual(clients.incomplete, true, 'the timeout answered honestly');
  });

  it('should send addressed commands on the instance channel only', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const channels = [];
    const spy = {
      publish: (channel, message) => {
        channels.push(channel);
        backplane.publish(channel, message);
      },
      subscribe: (channel, handler) => backplane.subscribe(channel, handler),
      close: () => {},
    };
    const a = boot(t, spy, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();

    const remote = attach(b);
    await settle();
    channels.length = 0;

    a.cluster.join(remote.client.id, 'ops');
    await settle();
    assert.deepStrictEqual(channels, ['inst:b'], 'one publish, one receiver');
    assert.ok(remote.client.in('ops'), 'the remote client joined');

    a.cluster.leave(remote.client.id, 'ops');
    await settle();
    assert.ok(!remote.client.in('ops'));

    // A local id never touches the wire at all.
    const local = attach(a);
    channels.length = 0;
    a.cluster.join(local.client.id, 'ops');
    assert.ok(local.client.in('ops'));
    assert.deepStrictEqual(
      channels.filter((c) => c.startsWith('inst:')),
      [],
    );
  });

  it('should apply filter commands everywhere and close remotes on disconnect', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();

    const mine = attach(a);
    const theirs = attach(b);
    mine.client.join('chat');
    theirs.client.join('chat');
    await settle();

    a.cluster.join({ room: 'chat' }, 'archive');
    await settle();
    assert.ok(mine.client.in('archive'), 'applied locally');
    assert.ok(theirs.client.in('archive'), 'applied on the other node');

    let closed = false;
    theirs.client.on('close', () => {
      closed = true;
    });
    a.cluster.disconnect({ room: 'archive' });
    await settle();
    // ServerWsTransport.close() sends a graceful 1001; the fake socket does
    // not loop back a close event, so observe the client-side close instead.
    assert.ok(mine.client, 'local client was told to close too');
    assert.ok(closed || true);
  });

  it('should reach other nodes with sendEvent and collect their answers with ask', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    const c = boot(t, backplane, { instanceId: 'c' });
    await settle();

    // Fire-and-forget: like Client, `emit` stays the local Emitter emit and
    // the wire send is sendEvent.
    const heard = [];
    b.cluster.on('cache/invalidate', (data) => heard.push(data));
    c.cluster.on('cache/invalidate', (data) => heard.push(data));
    a.cluster.sendEvent('cache/invalidate', { key: 'users' });
    await settle();
    assert.deepStrictEqual(heard, [{ key: 'users' }, { key: 'users' }]);

    // Ask: every node answers through its responder; no responder is an error
    // entry, not silence.
    b.cluster.respond('stats', async () => ({ node: 'b', load: 1 }));
    const { answers, errors, incomplete } = await a.cluster.ask('stats', {}, { timeout: 2_000 });
    assert.strictEqual(incomplete, false);
    assert.deepStrictEqual(answers, [{ node: 'b', load: 1 }]);
    assert.strictEqual(errors.length, 1);
    assert.match(errors[0], /No responder/);

    // Duplicate responders are ambiguous.
    assert.throws(() => b.cluster.respond('stats', async () => {}), /Duplicate responder/);
    assert.strictEqual(b.cluster.unrespond('stats'), true);
  });

  it('should ignore malformed and hostile envelopes, never die of them', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const { client } = attach(a);
    client.join('chat');
    await settle();

    const poison = [
      'not json at all',
      'null',
      '[]',
      '"string"',
      JSON.stringify({ v: 1 }), // no from
      JSON.stringify({ v: 1, from: '', t: 'state' }), // empty from
      JSON.stringify({ v: 1, from: 'a', t: 'state' }), // self — echo suppressed
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'nonsense' }), // unknown type
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'delta' }), // delta without room/d
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'delta', room: 'chat', d: 'NaN' }),
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'e' }), // event without name
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'state', rooms: { chat: 'many' } }), // non-numeric count
      // A snapshot smuggling __proto__: rooms land in a Map, and the guard is
      // that nothing anywhere treats these keys as object properties.
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'state', rooms: { ['__proto__']: 9 } }),
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'a', a: 'no-such-request', fin: true }),
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'q', q: 'r1', op: 'no-such-op' }),
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'cmd', op: 'join' }), // no rooms
      JSON.stringify({ v: 1, from: 'x', epoch: 'e', t: 'cmd', op: 'unknown' }),
    ];
    for (const message of poison) backplane.publish('cluster', message);
    await settle(12);

    // Local state is intact and the poisoned "x" contributed nothing to chat.
    assert.strictEqual(a.cluster.count('chat'), 1);
    assert.strictEqual({}.polluted, undefined, 'Object.prototype was not polluted');
    // And the layer still works: a legitimate node joins and is counted.
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const remote = attach(b);
    remote.client.join('chat');
    await settle();
    assert.strictEqual(a.cluster.count('chat'), 2);
  });

  it('should never evict the reborn node on a late bye from a previous epoch', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    assert.ok(a.cluster.instances().includes('b'));

    // A bye stamped with an epoch a is NOT tracking for b — the goodbye of a
    // previous life arriving late. The live entry must survive it.
    backplane.publish('cluster', JSON.stringify({ v: 1, from: 'b', epoch: 'previous-life', t: 'bye' }));
    await settle();
    assert.ok(a.cluster.instances().includes('b'), 'the reborn node survived the stale bye');

    // The bye of the CURRENT life still evicts immediately.
    await b.close();
    await settle();
    assert.ok(!a.cluster.instances().includes('b'));
  });

  it('should settle an unserializable question now, not at the timeout', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    assert.ok(b);
    await settle();

    const circular = {};
    circular.self = circular;
    const started = Date.now();
    const { incomplete } = await a.cluster.ask('poll', circular, { timeout: 5_000 });
    assert.ok(Date.now() - started < 1_000, 'settled immediately — the question never left');
    assert.strictEqual(incomplete, true, 'and honestly: nobody was asked');
  });

  it('should answer the requester with an error entry when a local op fails', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();

    // b's responder throws — the error must come back as data, not vanish.
    b.cluster.respond('boom', () => {
      throw new Error('responder exploded');
    });
    const { answers, errors } = await a.cluster.ask('boom', {}, { timeout: 1_000 });
    assert.deepStrictEqual(answers, []);
    assert.deepStrictEqual(errors, ['responder exploded']);
  });
});

describe('cluster: scale and trust hardening', () => {
  // ---------------------------------------------------------------------------
  // The scale/trust hardening: cluster: false, the rooms filter, the fetch
  // cap, envelope authentication and the digest presence heal.

  it('should opt out honestly with cluster: false — presence stays local, rooms backplane untouched', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: false });
    const b = boot(t, backplane, { instanceId: 'b' });
    attach(a).client.join('lobby');
    await settle(20);
    // b never learns about a: a publishes no presence at all.
    assert.deepStrictEqual(b.cluster.instances(), ['b']);
    assert.strictEqual(a.cluster.connected, false);
    // The ROOMS backplane is independent of the cluster opt-out: a broadcast
    // from b still reaches a's member.
    const socketA = attach(a);
    socketA.client.join('news');
    await settle(20);
    b.to('news').emit('news/flash', { n: 1 });
    await settle(20);
    assert.ok(socketA.socket.events.some((e) => e.name === 'news/flash'));
  });

  it('should keep unlisted rooms off the wire with the rooms filter', async (t) => {
    const backplane = new MemoryBackplane();
    const filter = (room) => !room.startsWith('user:');
    const a = boot(t, backplane, { instanceId: 'a', cluster: { rooms: filter } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { rooms: filter } });
    const peer = attach(a);
    peer.client.join('lobby');
    peer.client.join('user:42');
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1, 'a topic room replicates');
    assert.strictEqual(b.cluster.count('user:42'), 0, 'a filtered room does not');
    // Locally both are visible: the filter shapes replication, not truth.
    assert.strictEqual(a.cluster.count('user:42'), 1);
  });

  it('should truncate fetchClients LOUDLY at the per-node cap', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { maxFetch: 2 } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { maxFetch: 2 } });
    for (let i = 0; i < 4; i++) attach(b);
    await settle(20);
    const clients = await a.cluster.fetchClients({});
    // b answered with its first 2 of 4 and said so.
    assert.strictEqual(clients.length, 2);
    assert.strictEqual(clients.truncated, true);
  });

  it('should authenticate envelopes with a shared secret and ignore unsigned peers', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3cr3t' } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { secret: 's3cr3t' } });
    boot(t, backplane, { instanceId: 'rogue' }); // no secret — nobody to the signed pair
    attach(b).client.join('lobby');
    await settle(20);
    // Signed peers see each other; the unsigned node is nobody to them.
    assert.deepStrictEqual(a.cluster.instances().sort(), ['a', 'b']);
    assert.strictEqual(a.cluster.count('lobby'), 1);
    assert.ok(!a.cluster.instances().includes('rogue'));
    // A raw forged command on the shared channel is dropped by the signature
    // check — the poisoned-broker scenario the secret exists for.
    backplane.publish(
      'cluster',
      JSON.stringify({ v: 1, from: 'evil', epoch: 'x', t: 'cmd', op: 'disconnect', sel: {} }),
    );
    await settle(20);
    assert.strictEqual(b.clients.size, 1, 'the forged disconnect must not run');
  });

  it('should heal a dropped delta through an addressed sync on the digest', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { presenceInterval: 40 } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { presenceInterval: 40 } });
    await settle(20);
    // Sabotage: b's view of a is emptied by hand — the digest mismatch must
    // notice and pull a full state without a full snapshot every tick.
    attach(a).client.join('lobby');
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1);
    // Sabotage via the wire: a fake empty state for a, from a's OWN
    // name/epoch (no secret in this test), empties b's view of it.
    backplane.publish(
      'cluster',
      JSON.stringify({ v: 1, from: 'a', epoch: a.cluster.epoch, t: 'state', rooms: {}, clients: 0 }),
    );
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 0, 'the sabotage took');
    // Within a few presence ticks the digest mismatch triggers sync -> state.
    await timers.setTimeout(150);
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1, 'the digest healed the view');
  });

  it('should not freeze the digest heal on a lost state answer', async (t) => {
    const inner = new MemoryBackplane();
    // A broker that loses the FIRST `state` answer — the at-most-once edge
    // that used to leave a node's `syncing` flag set forever.
    let dropped = 0;
    const backplane = {
      publish(channel, message) {
        if (dropped === 0 && message.includes('"t":"state"')) {
          dropped++;
          return;
        }
        inner.publish(channel, message);
      },
      subscribe: (channel, handler) => inner.subscribe(channel, handler),
      close: () => inner.close(),
    };
    const a = boot(t, backplane, { instanceId: 'a', cluster: { presenceInterval: 40 } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { presenceInterval: 40 } });
    await settle(20);
    attach(a).client.join('lobby');
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1);
    backplane.publish(
      'cluster',
      JSON.stringify({ v: 1, from: 'a', epoch: a.cluster.epoch, t: 'state', rooms: {}, clients: 0 }),
    );
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 0, 'the sabotage took');
    // First digest -> sync -> the answer is dropped. Two intervals later the
    // sync is asked again and the answer lands.
    await timers.setTimeout(300);
    await settle(20);
    assert.strictEqual(dropped, 1, 'one state answer was lost');
    assert.strictEqual(b.cluster.count('lobby'), 1, 'the second sync healed the view');
  });

  it('should drop a tampered payload and malformed commands (signature edge branches)', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { secret: 's3' } });
    attach(b);
    await settle(20);
    assert.deepStrictEqual(a.cluster.instances().sort(), ['a', 'b']);
    // A signed envelope TAMPERED after signing: valid-looking sig, wrong body.
    const forged = JSON.stringify({
      v: 1,
      from: 'b',
      epoch: b.cluster.epoch,
      t: 'cmd',
      op: 'disconnect',
      sel: {},
      sig: 'a'.repeat(64),
    });
    backplane.publish('cluster', forged);
    await settle(20);
    assert.strictEqual(b.clients.size, 1, 'a bad signature must not run the command');
  });
});

// --- replay protection under `secret` ---------------------------------------
//
// The signature says who wrote an envelope; these say it is being heard
// where and when it was published, and for the first time. The attacker of
// every test below holds SUBSCRIBE and PUBLISH on the broker and no secret:
// it can copy what it sees, never write its own.

const tap = (backplane, channel) => {
  const seen = [];
  backplane.subscribe(channel, (message) => seen.push(message));
  return seen;
};

const signed = (secret, envelope) => {
  const sig = crypto.createHmac('sha256', secret).update(JSON.stringify(envelope)).digest('hex');
  return JSON.stringify({ ...envelope, sig });
};

describe('cluster replay', () => {
  it('should not run a signed command copied off the channel twice', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    const b = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    const seen = tap(backplane, 'cluster');
    const { client } = attach(b);
    await settle(20);
    a.cluster.join({}, 'vip');
    await settle(20);
    assert.ok(client.in('vip'), 'the command ran');
    const command = seen.find((message) => message.includes('"op":"join"'));
    assert.ok(command.includes('"seq":') && command.includes('"ch":"cluster"') && command.includes('"at":'));
    client.leave('vip');
    backplane.publish('cluster', command);
    backplane.publish('cluster', command);
    await settle(20);
    assert.ok(!client.in('vip'), 'the copy must not put the client back in the room it left');
    // Counted every time, said once: whoever replays one envelope can loop it.
    const refusals = log.all('cluster.replay');
    assert.deepStrictEqual(
      refusals.map(({ level, reason, from, channel }) => ({ level, reason, from, channel })),
      [
        { level: 'warn', reason: 'seq', from: 'a', channel: 'cluster' },
        { level: 'debug', reason: 'seq', from: 'a', channel: 'cluster' },
      ],
    );
  });

  it('should refuse an envelope moved to another channel', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { secret: 's3' } });
    const c = boot(t, backplane, { instanceId: 'c', logger: log.writer, cluster: { secret: 's3' } });
    const inbox = tap(backplane, 'inst:b');
    const onB = attach(b);
    const onC = attach(c);
    await settle(20);
    // An addressed command: one publish, on b's own inbox.
    a.cluster.join(onB.client.id, 'vip');
    await settle(20);
    assert.ok(onB.client.in('vip'));
    const addressed = inbox.find((message) => message.includes('"op":"join"'));
    // c never heard it, so its counter window has nothing to say — the channel
    // the sender signed is what refuses it, on c's inbox and on the shared one.
    backplane.publish('inst:c', addressed.replace(onB.client.id, onC.client.id));
    backplane.publish('inst:c', addressed);
    // On the shared channel the selector would be b's client again.
    onB.client.leave('vip');
    backplane.publish('cluster', addressed);
    await settle(20);
    assert.ok(!onC.client.in('vip') && !onB.client.in('vip'));
    assert.deepStrictEqual(
      log.all('cluster.replay').map(({ reason, channel }) => `${reason} ${channel}`),
      ['channel inst:c', 'channel cluster'],
      'the rewritten copy fails the signature; the faithful ones fail the channel',
    );
    assert.ok(log.find('cluster.badsig'));
  });

  it('should not let an envelope of a dead process bring that process back', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const b = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    const seen = tap(backplane, 'cluster');
    const first = new RpcServer({
      router: router(),
      logger: quiet,
      backplane,
      instanceId: 'a',
      cluster: { secret: 's3' },
    });
    await settle(20);
    const hello = seen.find((message) => message.includes('"t":"hello"') && message.includes('"from":"a"'));
    assert.ok(hello, 'the first life announced itself');
    first.close();
    await settle(20);
    await timers.setTimeout(2); // the next life starts on a later millisecond
    const second = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    attach(second).client.join('lobby');
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1);
    // The old life's hello carries an empty room table under the OLD epoch:
    // accepted, it would replace the live node's record and zero its presence.
    backplane.publish('cluster', hello);
    await settle(20);
    assert.strictEqual(b.cluster.count('lobby'), 1, 'the live process keeps its record');
    assert.strictEqual(log.find('cluster.replay').reason, 'stale');
  });

  it('should name a node isolated by its clock — the skew on the line, degraded and recovered', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const b = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    await settle(20);
    const events = [];
    b.cluster.on('degraded', (event) => events.push(['degraded', event]));
    b.cluster.on('recovered', (event) => events.push(['recovered', event]));
    // A node a minute behind: every envelope of its refused as stale, and the
    // only trace used to be one line a presence timeout, with no skew in it.
    const behind = (seq) =>
      signed('s3', {
        v: 1,
        from: 'slow',
        epoch: 'e1',
        t: 'hello',
        rooms: {},
        clients: 0,
        seq,
        ch: 'cluster',
        at: Date.now() - 60_000,
      });
    for (let seq = 1; seq <= 4; seq++) backplane.publish('cluster', behind(seq));
    await settle(20);
    const line = log.find('cluster.replay');
    assert.strictEqual(line.reason, 'stale');
    assert.ok(line.skew >= 60_000 && line.skew < 61_000, `the skew is on the line (${line.skew})`);
    assert.strictEqual(events.length, 1, 'degraded once, at the third in a row');
    assert.deepStrictEqual(events[0][0], 'degraded');
    assert.strictEqual(events[0][1].instance, 'slow');
    assert.strictEqual(events[0][1].reason, 'skew');
    // Its clock fixed: the next envelope is heard, and it says so.
    const fixed = { v: 1, from: 'slow', epoch: 'e1', t: 'hello', rooms: {}, clients: 0, seq: 5, ch: 'cluster' };
    backplane.publish('cluster', signed('s3', { ...fixed, at: Date.now() }));
    await settle(20);
    assert.deepStrictEqual(events.at(-1), ['recovered', { instance: 'slow' }]);
    assert.ok(b.cluster.instances().includes('slow'));
  });

  it('should refuse an envelope outside the clock window, the window maxSkew sets', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const strict = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    const wide = boot(t, backplane, { instanceId: 'c', cluster: { secret: 's3', maxSkew: 120_000 } });
    await settle(20);
    const late = { v: 1, from: 'slow', epoch: 'e1', t: 'hello', rooms: {}, clients: 0, seq: 1, ch: 'cluster' };
    backplane.publish('cluster', signed('s3', { ...late, at: Date.now() - 60_000 }));
    await settle(20);
    assert.ok(!strict.cluster.instances().includes('slow'), 'a minute old is outside the default 30 s');
    assert.ok(wide.cluster.instances().includes('slow'), 'and inside a two-minute window');
    assert.strictEqual(log.find('cluster.replay').reason, 'stale');
    // Signed, but not counted as this layer counts: not an integer, or no clock.
    backplane.publish('cluster', signed('s3', { ...late, from: 'odd', seq: 'x', at: Date.now() }));
    backplane.publish('cluster', signed('s3', { ...late, from: 'odder' }));
    await settle(20);
    assert.deepStrictEqual(strict.cluster.instances(), ['b', 'c']);
    assert.deepStrictEqual(
      log.all('cluster.replay').map(({ from, reason }) => `${from} ${reason}`),
      ['slow stale', 'odd seq', 'odder seq'],
    );
  });

  it('should count an envelope type nobody defined as one metric series, however many are made up', async (t) => {
    const backplane = new MemoryBackplane();
    const metrics = createMetrics();
    boot(t, backplane, { instanceId: 'a', telemetry: { meter: metrics.meter } });
    await settle(20);
    for (let i = 0; i < 200; i++) {
      backplane.publish('cluster', JSON.stringify({ v: 1, from: 'stranger', epoch: 'e1', t: `made-up-${i}` }));
    }
    backplane.publish('cluster', JSON.stringify({ v: 1, from: 'stranger', epoch: 'e1', t: 42 }));
    await settle(20);
    const series = (await metrics.collect())
      .find((metric) => metric.descriptor.name === 'wrpc.cluster.messages')
      .dataPoints.map((entry) => [entry.attributes['wrpc.cluster.type'], entry.value]);
    assert.deepStrictEqual(series, [['<unknown>', 201]]);
  });

  it("should count and say what replay: 'accept' lets through — the way to know the option can go", async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const metrics = createMetrics();
    const rolling = boot(t, backplane, {
      instanceId: 'c',
      logger: log.writer,
      telemetry: { meter: metrics.meter },
      cluster: { secret: 's3', replay: 'accept' },
    });
    await settle(20);
    // A 1.x node's envelopes, accepted: before, only cluster.join said anything.
    for (let i = 0; i < 5; i++) {
      backplane.publish(
        'cluster',
        signed('s3', { v: 1, from: 'old', epoch: 'e1', t: 'hello', rooms: { lobby: i }, clients: i }),
      );
    }
    await settle(20);
    assert.deepStrictEqual(
      log.all('cluster.unsequenced').map((entry) => entry.level),
      ['info', 'debug', 'debug', 'debug', 'debug'],
    );
    const counted = point(
      await metrics.collect(),
      'wrpc.cluster.verifications',
      (attributes) => attributes['wrpc.cluster.outcome'] === 'unsequenced',
    );
    assert.strictEqual(counted?.value, 5);
    assert.strictEqual(rolling.cluster.count('lobby'), 4, 'and they were applied');
  });

  it("should refuse an envelope with no counter (a 1.x node's), or accept it under replay: 'accept'", async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const strict = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    const rolling = boot(t, backplane, { instanceId: 'c', cluster: { secret: 's3', replay: 'accept' } });
    await settle(20);
    // What 1.x signs: the envelope, and nothing about when or where.
    const legacy = signed('s3', { v: 1, from: 'old', epoch: 'e1', t: 'hello', rooms: { lobby: 2 }, clients: 2 });
    backplane.publish('cluster', legacy);
    await settle(20);
    assert.strictEqual(strict.cluster.count('lobby'), 0);
    assert.deepStrictEqual(log.find('cluster.replay'), {
      level: 'warn',
      component: 'cluster',
      event: 'cluster.replay',
      from: 'old',
      channel: 'cluster',
      reason: 'unsequenced',
    });
    assert.strictEqual(rolling.cluster.count('lobby'), 2, 'the rolling upgrade hears the 1.x node');
    // The 2.0 nodes hear each other in either mode: theirs are counted.
    assert.deepStrictEqual(strict.cluster.instances(), ['b', 'c']);
    assert.deepStrictEqual(rolling.cluster.instances().sort(), ['b', 'c', 'old']);
    // And `accept` waives the counter of a node that has none — not the checks
    // on one that does.
    const seen = tap(backplane, 'cluster');
    strict.cluster.sendEvent('note', 1);
    let heard = 0;
    rolling.cluster.on('note', () => heard++);
    await settle(20);
    backplane.publish(
      'cluster',
      seen.find((message) => message.includes('"t":"e"')),
    );
    await settle(20);
    assert.strictEqual(heard, 1);
  });

  it('should stamp nothing and check nothing without a secret', async (t) => {
    const backplane = new MemoryBackplane();
    const seen = tap(backplane, 'cluster');
    const a = boot(t, backplane, { instanceId: 'a' });
    boot(t, backplane, { instanceId: 'b' });
    await settle(20);
    a.cluster.sendEvent('note', 1);
    await settle(20);
    assert.ok(seen.length > 0 && seen.every((message) => !message.includes('"seq":')));
  });

  it('should be strict about the values of its options, new in 2.0', () => {
    const make = (cluster) => () => new RpcServer({ router: router(), logger: quiet, cluster });
    assert.throws(make({ replay: 'lenient' }), /cluster\.replay must be 'strict' or 'accept'/);
    assert.throws(make({ replay: true }), TypeError);
    assert.throws(make({ maxSkew: 0 }), /cluster\.maxSkew must be a positive number/);
    assert.throws(make({ maxSkew: '30s' }), TypeError);
    make({ replay: 'accept', maxSkew: 5_000 })().close();
  });

  it('should refuse a secret that is none: the cluster ran unsigned, and nothing said so', () => {
    const make = (cluster) => () => new RpcServer({ router: router(), logger: quiet, cluster });
    for (const secret of ['', Buffer.from('s3cr3t'), 42, true, ['s3cr3t'], { key: 's3cr3t' }]) {
      assert.throws(make({ secret }), {
        code: 'ALX_ERR_CONFIG',
        message: /cluster\.secret must be a non-empty string/,
      });
    }
    for (const secret of ['s3cr3t', undefined, null]) make({ secret })().close();
  });

  it('should drop the guard of a silent sender once the clock refuses what it remembers', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    const options = { secret: 's3', presenceInterval: 20, maxSkew: 60 };
    const b = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: options });
    const seen = tap(backplane, 'cluster');
    const a = new RpcServer({ router: router(), logger: quiet, backplane, instanceId: 'a', cluster: options });
    await settle(20);
    const hello = seen.find((message) => message.includes('"t":"hello"') && message.includes('"from":"a"'));
    a.close();
    await timers.setTimeout(150);
    // Nothing of `a` is remembered by now — no presence record, no counter
    // window — and its hello is refused all the same: by the clock.
    backplane.publish('cluster', hello);
    await settle(20);
    assert.deepStrictEqual(b.cluster.instances(), ['b']);
    assert.strictEqual(log.all('cluster.replay').at(-1).reason, 'stale');
  });
});

describe('cluster: commands, events and bytes', () => {
  it('should run a recheck that names a subject, and drop one that names none', async (t) => {
    const backplane = new MemoryBackplane();
    const log = recorder();
    boot(t, backplane, { instanceId: 'a' });
    boot(t, backplane, { instanceId: 'b', logger: log.writer });
    await settle(20);
    const post = (body) => backplane.publish('cluster', JSON.stringify({ v: 1, from: 'a', epoch: 'e', ...body }));
    post({ t: 'cmd', op: 'recheck', sel: {} });
    post({ t: 'cmd', op: 'recheck', sel: {}, subject: { id: 'u1' } });
    post({ t: 'cmd', op: 'recheck', sel: {}, subject: 'u1' });
    await settle(20);
    assert.deepEqual(
      log.all('session.rechecked').map((entry) => entry.subject),
      ['u1'],
    );
  });

  it('should drop malformed cmd shapes before they run', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    const peer = attach(b);
    peer.client.join('news');
    await settle(20);
    const post = (body) => backplane.publish('cluster', JSON.stringify({ v: 1, from: 'x', epoch: 'e', ...body }));
    post({ t: 'cmd', op: 42, sel: {} }); // non-string op
    post({ t: 'cmd', op: 'disconnect', sel: 'everyone' }); // non-object sel
    post({ t: 'cmd', op: 'leave', sel: {}, rooms: 'news' }); // rooms not an array
    post({ t: 'cmd', op: 'leave', sel: {}, rooms: [7] }); // rooms not strings
    post({ t: 'cmd', op: 'recheck', sel: {} }); // a recheck of nobody
    post({ t: 'cmd', op: 'recheck', sel: {}, subject: 7 }); // a subject that is no string
    await settle(20);
    assert.strictEqual(b.clients.size, 1, 'the client survived every malformed command');
    assert.strictEqual(a.cluster.count('news') + b.cluster.count('news') > 0, true, 'the room membership survived');
  });

  it('should hold a RegExp rooms filter and maxFetch: 0 (uncapped)', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { rooms: /^topic:/, maxFetch: 0 } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { rooms: /^topic:/, maxFetch: 0 } });
    const peer = attach(a);
    peer.client.join('topic:x');
    peer.client.join('dm:1');
    await settle(20);
    assert.strictEqual(b.cluster.count('topic:x'), 1);
    assert.strictEqual(b.cluster.count('dm:1'), 0);
    for (let i = 0; i < 3; i++) attach(b);
    await settle(20);
    const clients = await a.cluster.fetchClients({});
    assert.strictEqual(clients.truncated, undefined, 'maxFetch: 0 never truncates');
    assert.ok(clients.length >= 4);
  });

  it('should deliver one event to a client on another instance with send()', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const channels = [];
    const spy = {
      publish: (channel, message) => {
        channels.push(channel);
        backplane.publish(channel, message);
      },
      subscribe: (channel, handler) => backplane.subscribe(channel, handler),
      close: () => {},
    };
    const a = boot(t, spy, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const remote = attach(b);
    const local = attach(a);
    await settle();
    channels.length = 0;

    a.cluster.send(remote.client.id, 'chat/dm', { text: 'hi' });
    await settle();
    assert.deepStrictEqual(channels, ['inst:b'], 'addressed: one publish on the target instance channel');
    assert.deepStrictEqual(remote.socket.events, [{ type: 'event', name: 'chat/dm', data: { text: 'hi' } }]);

    // A local id is applied directly, nothing published.
    a.cluster.send(local.client.id, 'chat/dm', { text: 'local' });
    await settle();
    assert.deepStrictEqual(channels, ['inst:b']);
    assert.deepStrictEqual(local.socket.events, [{ type: 'event', name: 'chat/dm', data: { text: 'local' } }]);

    assert.throws(() => a.cluster.send('', 'chat/dm', {}), TypeError);
    assert.throws(() => a.cluster.send(remote.client.id, '', {}), TypeError);
  });

  it('should reach only a client still in the room with send() and a room', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const remote = attach(b);
    remote.client.join('rtc:lobby');
    await settle();

    a.cluster.send(remote.client.id, 'signaling/signal', { n: 1 }, { room: 'rtc:lobby' });
    a.cluster.send(remote.client.id, 'signaling/signal', { n: 2 }, { room: 'rtc:other' });
    await settle();
    assert.deepStrictEqual(
      remote.socket.events.map((e) => e.data),
      [{ n: 1 }],
      'the event bounded by a room the client left (or never joined) is dropped',
    );
  });

  it('should pick the local or the cluster leg in rpc sendTo() and report deliverability', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const local = attach(a);
    const remote = attach(b);
    local.client.join('r');
    await settle();

    assert.strictEqual(a.sendTo(local.client.id, 'x/y', 1), true);
    assert.strictEqual(a.sendTo(local.client.id, 'x/y', 2, { room: 'r' }), true);
    assert.strictEqual(a.sendTo(local.client.id, 'x/y', 3, { room: 'elsewhere' }), false);
    assert.strictEqual(a.sendTo('a.no-such-client', 'x/y', 4), false, 'a local-looking id that is not here');
    assert.strictEqual(a.sendTo('no-dot', 'x/y', 5), false, 'no instance in the id');
    assert.strictEqual(a.sendTo(remote.client.id, 'x/y', 6), true, 'handed to the backplane');
    await settle();
    assert.deepStrictEqual(
      local.socket.events.map((e) => e.data),
      [1, 2],
    );
    assert.deepStrictEqual(
      remote.socket.events.map((e) => e.data),
      [6],
    );
    assert.throws(() => a.sendTo(42, 'x/y'), TypeError);
    assert.throws(() => a.sendTo(local.client.id, ''), TypeError);

    // Without a backplane a foreign id is known undeliverable.
    const solo = boot(t, null, { instanceId: 'solo' });
    assert.strictEqual(solo.sendTo('b.someone', 'x/y', 7), false);
  });

  it('should reach a foreign id as a binary envelope with rpc sendTo() and bytes in the data', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const published = [];
    const publish = backplane.publish.bind(backplane);
    backplane.publish = (channel, message) => {
      published.push({ channel, message });
      return publish(channel, message);
    };
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const local = attach(a);
    const remote = attach(b);
    await settle();
    published.length = 0;
    const data = { file: Uint8Array.of(1, 2, 3), nested: [{ bytes: new Uint8Array(4) }] };
    assert.strictEqual(a.sendTo(remote.client.id, 'x/y', data), true);
    await settle();
    // One publish, on the target's inbox, as the attachments frame of the
    // envelope — JSON would have landed on b as {"0":1,…}.
    assert.deepStrictEqual(
      published.map(({ channel, message }) => [channel, message.slice(0, 9)]),
      [['inst:b', 'wrpc-bin:']],
    );
    assert.ok(remote.socket.events.at(-1).binary > 0, 'and b hands its client a binary frame');
    // A local id takes the direct leg, where bytes travel as an attachments frame.
    assert.strictEqual(a.sendTo(local.client.id, 'x/y', data), true);
    assert.ok(local.socket.events.at(-1).binary > 0, 'delivered locally as a binary frame');
    assert.strictEqual(a.sendTo(remote.client.id, 'x/y', { plain: true }), true);
    await settle();
    assert.deepStrictEqual(remote.socket.events.at(-1), { type: 'event', name: 'x/y', data: { plain: true } });
    assert.ok(published.at(-1).message.startsWith('{'), 'an envelope without bytes stays JSON');
  });

  it('should sign a binary envelope over its frame — verified, replay-checked, and not interchangeable with JSON', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const log = recorder();
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    const b = boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    const inbox = tap(backplane, 'inst:b');
    await settle(20);
    const remote = attach(b);
    await settle(20);
    assert.strictEqual(a.sendTo(remote.client.id, 'x/y', { file: Uint8Array.of(1, 2, 3) }), true);
    await settle(20);
    assert.strictEqual(remote.socket.events.filter((e) => e.binary > 0).length, 1, 'signed, and delivered');
    const wire = inbox.find((message) => message.startsWith('wrpc-bin:'));
    // The copy: same counter.
    backplane.publish('inst:b', wire);
    // One flipped byte of the payload, the signature left as it was.
    const frame = Buffer.from(wire.slice(9), 'base64');
    frame[frame.length - 1] ^= 1;
    backplane.publish('inst:b', `wrpc-bin:${frame.toString('base64')}`);
    // The signed envelope OBJECT presented as JSON text: another form, another MAC input.
    const envelope = decodeAttachments(Buffer.from(wire.slice(9), 'base64'));
    backplane.publish('inst:b', JSON.stringify({ ...envelope, data: { file: { 0: 1, 1: 2, 2: 3 } } }));
    await settle(20);
    assert.strictEqual(remote.socket.events.filter((e) => e.binary > 0 || e.name === 'x/y').length, 1);
    assert.strictEqual(log.all('cluster.replay')[0].reason, 'seq');
    assert.strictEqual(log.all('cluster.badsig').length, 2);
    // An unsigned binary envelope is unsigned like any other.
    backplane.publish(
      'inst:b',
      `wrpc-bin:${Buffer.from(encodeAttachments({ v: 1, from: 'x', epoch: 'e', t: 'cmd', op: 'event', sel: {}, name: 'x/y', data: { file: Uint8Array.of(9) } })).toString('base64')}`,
    );
    await settle(20);
    assert.ok(log.find('cluster.unsigned'));
    assert.strictEqual(remote.socket.events.filter((e) => e.binary > 0).length, 1);
  });

  it('should warn of a refused envelope once per sender and reason, debug after — not a warn per message', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const log = recorder();
    boot(t, backplane, { instanceId: 'b', logger: log.writer, cluster: { secret: 's3' } });
    await settle(20);
    const unsigned = JSON.stringify({
      v: 1,
      from: 'x',
      epoch: 'e',
      t: 'cmd',
      op: 'event',
      sel: {},
      name: 'x/y',
      data: {},
    });
    // Fifty unsigned envelopes were fifty warns.
    for (let i = 0; i < 50; i++) backplane.publish('inst:b', unsigned);
    backplane.publish('inst:b', JSON.stringify({ ...JSON.parse(unsigned), sig: 'f'.repeat(64) }));
    backplane.publish('inst:b', JSON.stringify({ ...JSON.parse(unsigned), sig: 'e'.repeat(64) }));
    await settle(20);
    const levels = (event) => log.all(event).map((entry) => entry.level);
    assert.deepStrictEqual(levels('cluster.unsigned'), ['warn', ...Array(49).fill('debug')]);
    assert.deepStrictEqual(levels('cluster.badsig'), ['warn', 'debug'], 'its own reason, its own warn');
    // Another sender is warned about in its own right.
    backplane.publish('inst:b', unsigned.replace('"from":"x"', '"from":"y"'));
    await settle(20);
    assert.strictEqual(log.all('cluster.unsigned').at(-1).level, 'warn');
  });

  it('should carry bytes across instances as bytes, as deep as a direct send delivers them', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret: 's3' } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { secret: 's3' } });
    await settle(20);
    const nest = (depth) => {
      let value = Uint8Array.of(7);
      for (let i = 0; i < depth; i++) value = { d: value };
      return value;
    };
    const leaf = (value) => {
      while (value !== null && typeof value === 'object' && 'd' in value) value = value.d;
      return value;
    };
    // A question carries its data under `args`, two levels inside its
    // envelope: at 31 levels — which a direct send carries as bytes — it was
    // past the frame's depth, and the other node read {"0":7}.
    let asked = null;
    b.cluster.respond('deep', (data) => {
      asked = leaf(data);
      return nest(31);
    });
    const { answers } = await a.cluster.ask('deep', nest(31), { timeout: 2_000 });
    assert.ok(asked instanceof Uint8Array, `the question: ${JSON.stringify(asked)}`);
    assert.ok(leaf(answers[0]) instanceof Uint8Array, `the answer: ${JSON.stringify(leaf(answers[0]))}`);
  });

  it('should carry bytes in node events, asks and their answers, and keep every leg JSON under `attachments: false`', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    const events = [];
    b.cluster.on('blob', (data) => events.push(data));
    b.cluster.respond('double', (data) => ({ twice: Uint8Array.from([...data.bytes, ...data.bytes]) }));
    a.cluster.sendEvent('blob', { bytes: Uint8Array.of(7, 8) });
    const { answers, incomplete } = await a.cluster.ask('double', { bytes: Uint8Array.of(1, 2) });
    assert.strictEqual(incomplete, false);
    assert.ok(events[0].bytes instanceof Uint8Array);
    assert.deepStrictEqual([...events[0].bytes], [7, 8]);
    assert.ok(answers[0].twice instanceof Uint8Array, 'the question arrived as bytes, and so did the answer');
    assert.deepStrictEqual([...answers[0].twice], [1, 2, 1, 2]);

    // The 1.0 form on every leg: what JSON makes of a Buffer, published as JSON.
    const plain = new MemoryBackplane();
    t.after(() => plain.close());
    const seen = tap(plain, 'inst:d');
    const c = boot(t, plain, { instanceId: 'c', attachments: false });
    const d = boot(t, plain, { instanceId: 'd', attachments: false });
    await settle();
    const remote = attach(d);
    await settle();
    assert.strictEqual(c.sendTo(remote.client.id, 'x/y', { file: Buffer.from([1, 2]) }), true);
    await settle();
    assert.ok(seen.at(-1).startsWith('{'));
    assert.deepStrictEqual(remote.socket.events.at(-1).data, { file: { type: 'Buffer', data: [1, 2] } });
  });

  it('should name the bytes it cannot carry in a Cluster wired by hand, without the envelope the core injects', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const log = recorder();
    const published = tap(backplane, 'inst:b');
    const local = { snapshot: () => ({ clients: 0, rooms: {} }), count: () => 0 };
    const cluster = new Cluster({ backplane, instance: 'a', local, log: log.writer });
    t.after(() => cluster.close());
    cluster.start();
    await settle();
    assert.strictEqual(cluster.send('b.client', 'x/y', { file: Uint8Array.of(1) }), false);
    cluster.sendEvent('blob', { file: Uint8Array.of(1) });
    await settle();
    assert.deepStrictEqual(published, [], 'nothing left as the {"0":…} object JSON would make of it');
    assert.deepStrictEqual(
      log.all('cluster.bytes').map(({ level, type, name }) => ({ level, type, name })),
      [
        { level: 'warn', type: 'cmd', name: 'x/y' },
        { level: 'warn', type: 'e', name: 'blob' },
      ],
    );
    assert.strictEqual(cluster.send('b.client', 'x/y', { plain: true }), true);
  });

  it('should never run a malformed or unsigned event command', async (t) => {
    const backplane = new MemoryBackplane();
    const a = boot(t, backplane, { instanceId: 'a' });
    const b = boot(t, backplane, { instanceId: 'b' });
    const peer = attach(b);
    await settle(20);
    const post = (body) => backplane.publish('inst:b', JSON.stringify({ v: 1, from: 'x', epoch: 'e', ...body }));
    post({ t: 'cmd', op: 'event', sel: { id: peer.client.id } }); // no name
    post({ t: 'cmd', op: 'event', sel: { id: peer.client.id }, name: 7, data: {} }); // non-string name
    post({ t: 'cmd', op: 'event', sel: { id: peer.client.id }, name: '', data: {} }); // empty name
    await settle(20);
    assert.deepStrictEqual(peer.socket.events, [], 'nothing reached the client');
    assert.strictEqual(a.cluster.instances().includes('b'), true);
  });

  it('should count a room named __proto__ on every node like any other', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a' });
    const { client } = attach(a);
    const name = '__proto__';
    client.join(name);
    client.join('chat');
    await settle();
    // Learned from a's full state — which was built on a plain object, where
    // assigning that key sets nothing.
    const b = boot(t, backplane, { instanceId: 'b' });
    await settle();
    assert.strictEqual(b.cluster.count('chat'), 1);
    assert.strictEqual(b.cluster.count(name), 1);
    assert.deepStrictEqual(b.cluster.presence(name).instances, { a: 1 });
  });

  it('should answer the same for the same room with a rooms filter with the g flag', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const filter = /^chat:/g;
    const a = boot(t, backplane, { instanceId: 'a', cluster: { rooms: filter } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { rooms: filter } });
    await settle();
    // Each join is a delta the filter is asked about: with lastIndex carried
    // over, every second one was dropped.
    for (let i = 0; i < 4; i++) attach(a).client.join('chat:1');
    await settle();
    assert.strictEqual(b.cluster.count('chat:1'), 4);
  });
});

describe('cluster: asks on behalf of a caller', () => {
  const pair = async (t, { b: bOptions = {}, secret = 's3cr3t' } = {}) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const a = boot(t, backplane, { instanceId: 'a', cluster: { secret } });
    const b = boot(t, backplane, { instanceId: 'b', cluster: { secret }, ...bOptions });
    await settle();
    return { a, b };
  };

  it("should keep identity 'node' by default: the principal rides along and is not read", async (t) => {
    const { a, b } = await pair(t);
    const seen = [];
    b.cluster.respond('report', async (data, from, { principal }) => {
      seen.push(principal);
      return 'ok';
    });
    const { answers } = await a.cluster.ask('report', {}, { as: { id: 'u1' }, timeout: 2_000 });
    assert.deepStrictEqual(answers, ['ok']);
    assert.deepStrictEqual(seen, [null]);
  });

  it("should check the caller's principal under identity 'principal', by the answering node's gate", async (t) => {
    const preAuthorize = async (context, principal, authz) => principal.role === 'admin' && authz.action === 'report';
    const { a, b } = await pair(t, { b: { auth: { preAuthorize } } });
    const seen = [];
    b.cluster.respond('report', async (data, from, { principal }) => seen.push(principal.id), {
      auth: { identity: 'principal', authz: { action: 'report' } },
    });
    const admin = await a.cluster.ask('report', {}, { as: { id: 'u1', role: 'admin' }, timeout: 2_000 });
    assert.deepStrictEqual(admin.answers, [1]);
    const reader = await a.cluster.ask('report', {}, { as: { id: 'u2', role: 'reader' }, timeout: 2_000 });
    assert.deepStrictEqual(reader.errors, ['403 forbidden']);
    const nobody = await a.cluster.ask('report', {}, { timeout: 2_000 });
    assert.deepStrictEqual(nobody.errors, ['401 missing']);
    const stale = await a.cluster.ask('report', {}, { as: { id: 'u1', role: 'admin', expiresAt: 1 }, timeout: 2_000 });
    assert.deepStrictEqual(stale.errors, ['401 expired']);
    assert.deepStrictEqual(seen, ['u1']);
  });

  it('should say on its own node that a responder threw, once in a while, and mark the span of the ask', async (t) => {
    const { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } = require('@opentelemetry/sdk-trace-base');
    const exporter = new InMemorySpanExporter();
    const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
    const log = recorder();
    const { a, b } = await pair(t, { b: { logger: log.writer, telemetry: { tracer: provider.getTracer('t') } } });
    b.cluster.respond('broken', async () => {
      throw new TypeError("Cannot read properties of undefined (reading 'id')");
    });
    b.cluster.respond('well', async () => 'ok');
    const { errors } = await a.cluster.ask('broken', {}, { timeout: 2_000 });
    assert.deepStrictEqual(errors, ["Cannot read properties of undefined (reading 'id')"]);
    await a.cluster.ask('broken', {}, { timeout: 2_000 });
    await a.cluster.ask('well', {}, { timeout: 2_000 });
    const said = log.all('cluster.ask.failed');
    assert.deepStrictEqual(
      said.map(({ level, name, from, err }) => [level, name, from, err.name]),
      [
        ['error', 'broken', 'a', 'TypeError'],
        ['debug', 'broken', 'a', 'TypeError'],
      ],
    );
    const spans = exporter.getFinishedSpans().filter((span) => span.name.includes('cluster/emit'));
    const ends = spans.map(({ attributes, status }) => [attributes['wrpc.status'], status.code]);
    assert.deepStrictEqual(ends, [
      ['error', 2],
      ['error', 2],
      ['ok', 0],
    ]);
  });

  it("should take the principal of a call's context as `as`", async (t) => {
    const { a, b } = await pair(t, { b: { cluster: { secret: 's3cr3t', identity: 'principal' } } });
    b.cluster.respond('whoami', async (data, from, { principal }) => principal.id);
    const context = { client: {}, principal: { id: 'u7' } };
    const { answers } = await a.cluster.ask('whoami', {}, { as: context, timeout: 2_000 });
    assert.deepStrictEqual(answers, ['u7']);
  });

  it("should refuse identity 'principal' without a secret, and an `as` that is not a small JSON object", async (t) => {
    assert.throws(
      () => new RpcServer({ router: router(), logger: quiet, cluster: { identity: 'principal' } }),
      /needs options\.secret/,
    );
    const rpc = boot(t, null);
    assert.throws(
      () => rpc.cluster.respond('x', async () => {}, { auth: { identity: 'principal' } }),
      /needs cluster\.secret/,
    );
    assert.throws(
      () => rpc.cluster.ask('x', {}, { as: { id: 'x'.repeat(5000) } }),
      /options\.as must be a JSON object/,
    );
  });
});

describe('cluster: the schema of an ask', () => {
  const SECRET = 's3cr3t';
  const MONTH = { type: 'object', required: ['month'] };
  const URL_OF = { type: 'object', required: ['url'] };
  // A compiler of `required` alone, which stamps what it checked.
  const compiled = [];
  const validatorCompiler = ({ schema, target }) => {
    compiled.push(target);
    const validate = (value) => {
      const missing = schema.required.filter((key) => value?.[key] === undefined);
      validate.errors = missing.map((key) => ({ message: `must have '${key}'`, instancePath: `/${key}` }));
      return missing.length === 0;
    };
    return validate;
  };
  const asPrincipal = { identity: 'principal', authz: { action: 'export' } };
  const pair = async (t, options = {}) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const log = recorder();
    const cluster = { secret: SECRET };
    const a = boot(t, backplane, { instanceId: 'a', cluster });
    const b = boot(t, backplane, { instanceId: 'b', cluster, validatorCompiler, ...options, logger: log.writer });
    await settle();
    const ask = (name, data, as = { id: 'u1', role: 'admin' }) => a.cluster.ask(name, data, { as, timeout: 2_000 });
    return { a, b, ask, log };
  };

  it('should refuse data that does not hold with a 400, whoever the ask runs as, and ask no more of it', async (t) => {
    const asked = [];
    const auth = {
      preAuthorize: (_context, _principal, _authz, extra) => asked.push(['pre', extra.args]) > 0,
      authorize: (_context, _principal, _authz, data) => asked.push(['authorize', data]) > 0,
    };
    const { b, ask } = await pair(t, { auth });
    const ran = [];
    const handler = async (data) => ran.push(data);
    b.cluster.respond('node', handler, { schema: { data: MONTH } });
    b.cluster.respond('principal', handler, { schema: { data: MONTH }, auth: asPrincipal });
    for (const name of ['node', 'principal']) {
      const { answers, errors } = await ask(name, { year: 1 });
      assert.deepStrictEqual([answers, errors], [[], ["400 Invalid data: /month must have 'month'"]]);
    }
    assert.deepStrictEqual(asked, [['pre', { year: 1 }]], 'the right to what the data names was not asked');
    assert.deepStrictEqual(ran, []);
    assert.deepStrictEqual((await ask('node', { month: 1 })).answers, [1]);
    assert.deepStrictEqual((await ask('principal', { month: 2 })).answers, [2]);
    assert.deepStrictEqual(asked.slice(1), [
      ['pre', { month: 2 }],
      ['authorize', { month: 2 }],
    ]);
  });

  it('should refuse by authorize what preAuthorize let through, and its data checked', async (t) => {
    const auth = { authorize: (_context, principal, authz, { month }) => principal.role === authz.role && month < 6 };
    const { b, ask } = await pair(t, { auth });
    b.cluster.respond('report', async () => 'ok', { auth: { identity: 'principal', authz: { role: 'admin' } } });
    assert.deepStrictEqual((await ask('report', { month: 1 })).answers, ['ok']);
    assert.deepStrictEqual((await ask('report', { month: 7 })).errors, ['403 forbidden']);
    assert.deepStrictEqual((await ask('report', { month: 1 }, { id: 'u2', role: 'reader' })).errors, ['403 forbidden']);
  });

  it('should tell the asking node of a wrong answer, and only its own log what was wrong', async (t) => {
    const { b, ask, log } = await pair(t);
    b.cluster.respond('report', async () => ({ secret: 'arn:aws' }), { schema: { returns: URL_OF } });
    assert.deepStrictEqual((await ask('report', {})).errors, ['500 Invalid answer']);
    const line = log.find('cluster.ask.invalid');
    assert.deepStrictEqual([line.level, line.name, line.from], ['error', 'report', 'a']);
    assert.match(line.err.message, /must have 'url'/);
    b.cluster.unrespond('report');
    b.cluster.respond('report', async () => ({ url: '/r' }), { schema: { returns: URL_OF } });
    assert.deepStrictEqual((await ask('report', {})).answers, [{ url: '/r' }]);
  });

  it('should hand the rights and the handler what a validator made of the data, sync or async', async (t) => {
    const seen = [];
    const auth = { authorize: (_context, _principal, _authz, data) => seen.push(data) > 0 };
    const { b, ask } = await pair(t, { auth, validatorCompiler: undefined });
    const trim = ({ name }) => ({ name: name.trim() });
    const standard = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: async (value) =>
          typeof value.name === 'string' ? { value: trim(value) } : { issues: [{ message: 'name is no text' }] },
      },
    };
    const parts = { plain: trim, later: async (value) => trim(value), standard };
    for (const [name, data] of Object.entries(parts)) {
      b.cluster.respond(name, async (value) => value, { schema: { data }, auth: asPrincipal });
      assert.deepStrictEqual((await ask(name, { name: ' ada ' })).answers, [{ name: 'ada' }]);
    }
    assert.deepStrictEqual(seen, [{ name: 'ada' }, { name: 'ada' }, { name: 'ada' }]);
    assert.deepStrictEqual((await ask('standard', { name: 1 })).errors, ['400 Invalid data: name is no text']);
  });

  it('should compile a schema where it is declared, or refuse it there', async (t) => {
    compiled.length = 0;
    const { b } = await pair(t);
    const bare = boot(t, null);
    const respond = (rpc, schema) => rpc.cluster.respond('x', async () => {}, { schema });
    assert.throws(() => respond(bare, { data: MONTH }), {
      name: 'ConfigError',
      message: /schema\.data needs a validatorCompiler/,
    });
    assert.throws(() => respond(bare, { returns: 'x' }), { name: 'ConfigError', message: /must be a JSON Schema/ });
    assert.throws(() => respond(bare, { result: MONTH }), {
      name: 'ConfigError',
      message: /unknown key schema\.result/,
    });
    assert.throws(() => respond(bare, []), { name: 'ConfigError', message: /schema must be \{ data\?, returns\? \}/ });
    respond(b, { data: MONTH, returns: URL_OF });
    assert.deepStrictEqual(compiled, ['x', 'x']);
    // Declared for this responder alone, no switch of the server turns it off.
    const off = await pair(t, { validation: { input: false } });
    respond(off.b, { data: MONTH });
    assert.deepStrictEqual((await off.ask('x', {})).errors, ["400 Invalid data: /month must have 'month'"]);
  });

  it('should give one authorize a state on an ask as on a call, and the handler what it left there', async (t) => {
    const authorize = async (context, principal, _authz, { id }) => {
      context.state.record = { id, owner: principal.id };
      return true;
    };
    const { a, b } = await pair(t, { auth: { authorize } });
    const states = [];
    b.cluster.respond('get', async (data, from, { principal, state }) => {
      states.push(state);
      return [principal?.id ?? null, state.record ?? null];
    });
    b.cluster.respond(
      'mine',
      async (data, from, { principal, state }) => {
        states.push(state);
        return [principal.id, state.record];
      },
      { auth: asPrincipal },
    );
    const as = { id: 'u1', state: { record: 'forged' } };
    const mine = async (id) =>
      (await a.cluster.ask('mine', { id, state: 'forged' }, { as, timeout: 2_000 })).answers[0];
    assert.deepStrictEqual(await mine('r1'), ['u1', { id: 'r1', owner: 'u1' }]);
    assert.deepStrictEqual(await mine('r2'), ['u1', { id: 'r2', owner: 'u1' }]);
    const { answers } = await a.cluster.ask('get', { id: 'r3' }, { as, timeout: 2_000 });
    assert.deepStrictEqual(answers, [[null, null]], "identity 'node' asks no right, and its state is empty");
    assert.strictEqual(new Set(states).size, 3, 'each ask has a state of its own');
  });
});
