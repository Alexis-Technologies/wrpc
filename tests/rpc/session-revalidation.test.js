'use strict';

// A live session and its row in the store (since 4.0): read again in place,
// never over a write on its way, never back from a revocation; a store that
// hangs or fails is rested for the whole host.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { MemorySessionStore } = require('../../index.js');
const { SessionManager, READ_DEADLINE, hashToken } = require('../../src/rpc/sessions.js');
const { RemoteStore } = require('../helpers/store.js');
const { recorder } = require('../helpers/recorder.js');

const managed = (store, logger = false) => new SessionManager({ store }, logger);

describe('SessionManager.revalidate', () => {
  it("should put the fresher row into the session's own state object", async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1', role: 'admin', cart: 1 });
    const sessions = managed(store);
    const session = await sessions.restore('t');
    const { state } = session;
    store.rows.set('t', { id: 'u1', role: 'guest' });
    assert.equal(await sessions.revalidate(session), true);
    assert.equal(session.state, state);
    assert.deepEqual({ ...state }, { id: 'u1', role: 'guest' });
  });

  it('should wait for a write on its way instead of putting the old state back', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    store.setDelay = 30;
    const sessions = managed(store);
    const session = await sessions.restore('t');
    session.state.cart = 'x';
    assert.equal(await sessions.revalidate(session), true);
    assert.equal(session.state.cart, 'x');
    assert.deepEqual(store.rows.get('t'), { id: 'u1', cart: 'x' });
  });

  it('should keep a state written while the row was being read', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const sessions = managed(store);
    const session = await sessions.restore('t');
    store.getDelay = 30;
    const asked = sessions.revalidate(session);
    await timers.setTimeout(5);
    session.state.cart = 'x';
    assert.equal(await asked, true);
    assert.equal(session.state.cart, 'x');
  });

  it('should end a session whose row is gone as expired, and tell its holder once', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const sessions = managed(store);
    const session = await sessions.restore('t');
    const ends = [];
    session.onEnd((reason) => ends.push(reason));
    store.rows.delete('t');
    assert.equal(await sessions.revalidate(session), false);
    assert.equal(session.ended, true);
    assert.equal(session.endReason, 'expired');
    session.end();
    assert.equal(session.endReason, 'revoked');
    assert.deepEqual(ends, ['expired']);
  });

  it('should end a session whose save found no row as expired', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const session = await managed(store).restore('t');
    store.rows.delete('t');
    session.state.cart = 'x';
    await timers.setImmediate();
    assert.equal(session.endReason, 'expired');
  });

  it('should not bring back a session ended while its row was being read', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const sessions = managed(store);
    const session = await sessions.restore('t');
    store.getDelay = 20;
    const asked = sessions.revalidate(session);
    await timers.setTimeout(5);
    session.end();
    assert.equal(await asked, false);
    assert.equal(session.endReason, 'revoked');
  });

  it('should move readAt to when the store was asked', async () => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const sessions = managed(store);
    const session = await sessions.restore('t');
    const first = session.readAt;
    await timers.setTimeout(15);
    await sessions.revalidate(session);
    assert.ok(session.readAt > first);
  });
});

describe('SessionManager: a revocation against the reads in flight', () => {
  const inFlight = async (spec) => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    store.getDelay = 20;
    const sessions = managed(store);
    const asked = sessions.restore('t');
    await timers.setTimeout(5);
    sessions.revoked(spec);
    return { sessions, session: await asked };
  };

  it('should drop the answer a revoked token was read with', async () => {
    assert.equal((await inFlight({ token: hashToken('t') })).session, null);
  });

  it('should restore nothing it names until its rows are gone, and leave it to the store then', async () => {
    const { sessions } = await inFlight({ token: hashToken('t') });
    assert.equal(await sessions.restore('t'), null);
    sessions.revoked({ token: hashToken('t') }, true);
    assert.notEqual(await sessions.restore('t'), null);
  });

  it('should not wait for good for a word that never comes', async (t) => {
    t.mock.timers.enable({ apis: ['Date'], now: 1_000 });
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const sessions = managed(store);
    sessions.revoked({ subject: 'u1' });
    assert.equal(await sessions.restore('t'), null);
    t.mock.timers.setTime(1_000 + READ_DEADLINE);
    assert.notEqual(await sessions.restore('t'), null);
  });

  it('should drop the answer of a revoked subject, but the token it spares', async () => {
    assert.equal((await inFlight({ subject: 'u1' })).session, null);
    assert.notEqual((await inFlight({ subject: 'u1', except: hashToken('t') })).session, null);
    assert.notEqual((await inFlight({ subject: 'u2' })).session, null);
  });
});

describe('SessionManager: a store that fails its re-reads', () => {
  const troubled = async (count) => {
    const store = new RemoteStore();
    const log = recorder();
    const sessions = managed(store, log.writer);
    const held = [];
    for (let i = 0; i < count; i++) {
      store.rows.set(`t${i}`, { id: `u${i}` });
      held.push(await sessions.restore(`t${i}`));
    }
    store.reads.length = 0;
    return { store, log, sessions, held };
  };

  it('should rest the store for every session after three failures in a row, and say it once', async () => {
    const { store, log, sessions, held } = await troubled(10);
    store.fail = true;
    for (const session of held) await assert.rejects(sessions.revalidate(session));
    assert.equal(store.reads.length, 3);
    assert.ok(sessions.retryAt > Date.now());
    assert.equal(held[0].ended, false);
    const warned = log.all('session.revalidate').filter((entry) => entry.level === 'warn');
    assert.equal(warned.length, 1);
  });

  it('should let one read through once the rest is over, and recover with it', async (t) => {
    const { store, log, sessions, held } = await troubled(4);
    store.fail = true;
    for (const session of held) await assert.rejects(sessions.revalidate(session));
    const until = sessions.retryAt;
    t.mock.timers.enable({ apis: ['Date'], now: until + 1 });
    store.fail = false;
    store.reads.length = 0;
    const [first, second] = await Promise.allSettled([sessions.revalidate(held[0]), sessions.revalidate(held[1])]);
    assert.deepEqual([first.value, second.status], [true, 'rejected']);
    assert.equal(store.reads.length, 1);
    assert.equal(sessions.retryAt, 0);
    assert.equal(await sessions.revalidate(held[1]), true);
    assert.ok(log.find('session.store.recovered'));
  });

  it('should give up on a read the store never answers', async (t) => {
    const { store, sessions, held } = await troubled(1);
    store.hang = true;
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const asked = assert.rejects(sessions.revalidate(held[0]), { code: 503 });
    await timers.setImmediate();
    t.mock.timers.tick(READ_DEADLINE);
    await asked;
    assert.equal(held[0].ended, false);
  });
});

describe('deleteBySubject', () => {
  it('should delete the rows of a subject from the memory store, but the one to spare', async () => {
    const store = new MemorySessionStore();
    const sessions = managed(store);
    for (const [token, id] of [
      ['x', 'u1'],
      ['y', 'u1'],
      ['z', 'u2'],
    ]) {
      sessions.create(token, { id });
    }
    await timers.setImmediate();
    assert.equal(await sessions.destroySubject('u1', 'y'), 1);
    assert.equal(await store.get('x'), null);
    assert.notEqual(await store.get('y'), null);
    assert.notEqual(await store.get('z'), null);
  });

  it('should find a row whose id was assigned after it was created', async () => {
    const store = new MemorySessionStore();
    const sessions = managed(store);
    const session = sessions.create('x', {});
    session.state.id = 'u1';
    await timers.setImmediate();
    assert.equal(await sessions.destroySubject('u1'), 1);
  });

  it('should answer null with a warning for a store that cannot', async () => {
    const log = recorder();
    assert.equal(await managed(new RemoteStore(), log.writer).destroySubject('u1'), null);
    const warned = log.find('session.revoke.rows');
    assert.deepEqual([warned.level, warned.reason], ['warn', 'unsupported']);
  });
});
