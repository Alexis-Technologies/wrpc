'use strict';

// The right to what a call named (`auth.authorize`, since 4.0), for as long
// as what the call left behind lasts: a feed, a watch, a room. A member taken
// out of an organization loses what they had of it at the next look or at a
// `recheck`, and nothing of another one — which a check in a hook, that runs
// once, never noticed.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const bearer = { headers: { authorization: 'Bearer t' } };

// The organizations of `u1`, which `authorize` asks as it would a database:
// `reads` counts, and `hold` makes the next reads wait.
const membership = (...orgs) => {
  const members = {
    orgs: new Set(orgs),
    reads: [],
    hold: null,
    async has(org) {
      members.reads.push(org);
      const isMember = members.orgs.has(org);
      if (members.hold !== null) await members.hold;
      return isMember;
    },
  };
  return members;
};

const ticking = async function* () {
  for (let i = 0; ; i++) {
    yield i;
    await timers.setTimeout(5);
  }
};

const boot = async (t, members, { auth = {}, units = {}, options = {} } = {}) => {
  const ended = [];
  const watch = async (context, { org }) => {
    const { signal } = context.watch();
    const say = () => ended.push([org, signal.reason.code]);
    if (signal.aborted) say();
    else signal.addEventListener('abort', say);
  };
  const enter = async (context, { org }) => context.join(`org:${org}`);
  const enterAll = async (context, { orgs }) => {
    for (const org of orgs) context.join(`org:${org}`);
  };
  const store = new RemoteStore();
  store.rows.set('t', { id: 'u1' });
  const own = {
    feed: procedure({ handler: ticking }),
    watch: procedure({ handler: watch }),
    enter: procedure({ handler: enter }),
    enterAll: procedure({ handler: enterAll }),
  };
  const authorize = async (_context, _principal, _authz, { org, orgs = [org] }) => {
    for (const one of orgs) if (!(await members.has(one))) return false;
    return true;
  };
  const booted = await bootServer(t, {
    router: defineRouter({ p: { ...own, ...units } }),
    sessions: { store, transport: bearerTransport() },
    auth: { revalidate: 0, authorize, ...auth },
    ...options,
  });
  const client = await connectClient(t, booted.url, bearer);
  await client.load('p');
  const { rpc } = booted.server;
  const isIn = (org) => rpc.rooms.count(`org:${org}`) === 1;
  const recheck = () => rpc.recheck({ subject: 'u1' });
  const left = [];
  client.on('rooms-left', ({ rooms, code }) => left.push(...rooms.map((room) => [room, code])));
  const subscribe = (args) => {
    const feed = { values: 0, error: null };
    const onError = ({ code, details }) => (feed.error = [code, details?.reason]);
    client.api.p.feed.subscribe(args, { onData: () => feed.values++, onError });
    return feed;
  };
  return { ...booted, rpc, client, ended, left, isIn, recheck, subscribe };
};

// What takes the right away, and how it comes to be noticed.
const ways = {
  'a recheck': { auth: { revalidate: 0 }, notice: ({ recheck }) => recheck() },
  'the next look': { auth: { revalidate: 40 }, notice: async () => {} },
};

describe('auth.authorize: a right to one thing, taken away', () => {
  for (const [way, { auth, notice }] of Object.entries(ways)) {
    it(`should end the feed and the watch of it by ${way}, and leave those of another`, async (t) => {
      const members = membership('o1', 'o2');
      const world = await boot(t, members, { auth });
      const [one, two] = [world.subscribe({ org: 'o1' }), world.subscribe({ org: 'o2' })];
      await waitFor(() => one.values > 0 && two.values > 0);
      await world.client.call('p/watch', { org: 'o1' });
      await world.client.call('p/watch', { org: 'o2' });
      members.orgs.delete('o1');
      await notice(world);
      await waitFor(() => one.error !== null && world.ended.length > 0, { timeout: 1500 });
      assert.deepEqual(one.error, [403, 'forbidden']);
      assert.deepEqual(world.ended, [['o1', 403]]);
      const { values } = two;
      await waitFor(() => two.values > values + 3, 'the other feed goes on');
      assert.equal(two.error, null);
    });

    for (const gone of ['o1', 'o2']) {
      const stays = gone === 'o1' ? 'o2' : 'o1';
      it(`should take the caller out of ${gone} by ${way}, and out of no other room`, async (t) => {
        const members = membership('o1', 'o2');
        const world = await boot(t, members, { auth });
        await world.client.call('p/enter', { org: 'o1' });
        await world.client.call('p/enter', { org: 'o2' });
        members.orgs.delete(gone);
        await notice(world);
        await waitFor(() => !world.isIn(gone), { timeout: 1500 });
        await waitFor(() => world.left.length > 0);
        assert.deepEqual(world.left, [[`org:${gone}`, 403]]);
        await timers.setTimeout(60);
        assert.equal(world.isIn(stays), true);
      });
    }
  }

  it('should ask once for all the rooms of one call, and leave them together', async (t) => {
    const members = membership('o1', 'o2');
    const world = await boot(t, members);
    await world.client.call('p/enterAll', { orgs: ['o1', 'o2'] });
    members.reads.length = 0;
    await world.recheck();
    assert.deepEqual(members.reads, ['o1', 'o2'], 'one look, of the whole list');
    assert.deepEqual([world.isIn('o1'), world.isIn('o2')], [true, true]);
    members.orgs.delete('o2');
    await world.recheck();
    assert.deepEqual([world.isIn('o1'), world.isIn('o2')], [false, false]);
  });
});

describe('auth.authorize: the rooms of many calls', () => {
  it('should keep one record for a room that is entered again, and never leave it for that', async (t) => {
    const members = membership('o1');
    const world = await boot(t, members);
    const seen = [];
    world.rpc.rooms.join = ((join) => (client, room) => {
      seen.push(room);
      return join.call(world.rpc.rooms, client, room);
    })(world.rpc.rooms.join);
    const answers = [];
    for (let i = 0; i < 5; i++) answers.push(await world.client.call('p/enter', { org: 'o1' }));
    assert.deepEqual(answers, [true, false, false, false, false]);
    members.reads.length = 0;
    await world.recheck();
    assert.deepEqual(members.reads, ['o1'], 'the last call stands for the room');
    assert.deepEqual(world.left, []);
    members.orgs.clear();
    await world.recheck();
    assert.equal(world.isIn('o1'), false);
  });

  it('should hold a connection to maxSubscriptions of them, and give a place back with a room', async (t) => {
    const members = membership('o1', 'o2', 'o3');
    const leave = procedure({ handler: async (context, { org }) => context.client.leave(`org:${org}`) });
    const world = await boot(t, members, { units: { leave }, options: { maxSubscriptions: 2 } });
    const enter = (org) =>
      world.client.call('p/enter', { org }).then(
        () => 'in',
        ({ code }) => code,
      );
    assert.deepEqual([await enter('o1'), await enter('o2'), await enter('o3')], ['in', 'in', 429]);
    assert.equal(world.isIn('o3'), false);
    assert.equal(await enter('o2'), 'in', 'a room entered again takes no place of its own');
    await world.client.call('p/leave', { org: 'o1' });
    assert.equal(await enter('o3'), 'in');
  });

  it('should ask nothing for a room where a policy asks no right, however many calls entered', async (t) => {
    const world = await boot(t, membership(), { auth: { authorize: false }, options: { maxSubscriptions: 2 } });
    for (const org of ['o1', 'o2', 'o3', 'o4']) await world.client.call('p/enter', { org });
    assert.deepEqual(['o1', 'o2', 'o3', 'o4'].map(world.isIn), [true, true, true, true]);
    await world.rpc.revoke({ token: 't' });
    assert.deepEqual(['o1', 'o2', 'o3', 'o4'].map(world.isIn), [false, false, false, false]);
  });
});

describe('auth.authorize: a recheck that comes while it is asked', () => {
  it('should end a feed whose right was read before the recheck, and answered after it', async (t) => {
    const members = membership('o1');
    const world = await boot(t, members);
    const answer = Promise.withResolvers();
    members.hold = answer.promise;
    const feed = world.subscribe({ org: 'o1' });
    await waitFor(() => members.reads.length === 1);
    members.orgs.clear();
    await world.recheck();
    members.hold = null;
    // What was read says that they are a member still.
    answer.resolve();
    await waitFor(() => feed.error !== null, { timeout: 3000 });
    assert.deepEqual(feed.error, [403, 'forbidden']);
  });

  it('should leave a room entered on a right that was read before the recheck', async (t) => {
    const members = membership('o1');
    const world = await boot(t, members);
    const answer = Promise.withResolvers();
    members.hold = answer.promise;
    const entered = world.client.call('p/enter', { org: 'o1' });
    await waitFor(() => members.reads.length === 1);
    members.orgs.clear();
    await world.recheck();
    members.hold = null;
    answer.resolve();
    await entered;
    await waitFor(() => !world.isIn('o1') && world.left.length > 0, { timeout: 3000 });
    assert.deepEqual(world.left, [['org:o1', 403]]);
  });

  it('should ask about many things a few at a time, and hold none up behind one that hangs', async (t) => {
    const members = membership();
    const orgs = Array.from({ length: 20 }, (_, i) => `o${i}`);
    for (const org of orgs) members.orgs.add(org);
    const world = await boot(t, members);
    for (const org of orgs) await world.client.call('p/enter', { org });
    let running = 0;
    let most = 0;
    const { has } = members;
    members.has = async (org) => {
      if (org === 'o0') return new Promise(() => {});
      most = Math.max(most, ++running);
      await timers.setTimeout(5);
      running--;
      return has(org);
    };
    members.orgs.delete('o19');
    void world.recheck();
    await waitFor(() => !world.isIn('o19'), { timeout: 1000 });
    assert.ok(most > 1 && most <= 8, `${most} at a time`);
  });
});
