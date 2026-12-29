'use strict';

// Rooms a call joined for the identity it was admitted as (since 4.0):
// `context.join(room)` lasts as long as that identity does on the
// connection, and the peer hears `system/rooms-left` when it is over.
// `client.join` stays for good.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcClient } = require('../../index.js');
const { WrpcClientProxy, ClientEventTransport } = require('../../src/worker/index.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

// `jwt:<id>:<expiresAt>` stands for a JWT: no row, a function judges it.
const authenticate = (context, { credential, principal }) => {
  if (principal !== null) return principal;
  if (!credential?.startsWith('jwt:')) return null;
  const parts = credential.split(':');
  return { id: parts[1], expiresAt: Number(parts[2]) };
};
const jwt = (id, ms) => `jwt:${id}:${Date.now() + ms}`;

const router = () =>
  defineRouter({
    p: {
      join: procedure({ handler: async (context, { room }) => context.join(room) }),
      open: procedure({ access: 'public', handler: async (context, { room }) => context.join(room) }),
      forGood: procedure({ handler: async (context, { room }) => context.client.join(room) }),
      whoami: procedure({ handler: async (context) => context.principal?.id }),
      renew: procedure({
        access: 'public',
        handler: async (context, { token, id }) => context.client.startSession(token, { id }),
      }),
      restore: procedure({
        access: 'public',
        handler: async (context, { token }) => context.client.restoreSession(token),
      }),
    },
  });

const boot = async (t, { auth = {}, rows = { t: { id: 'u1' } }, store = new RemoteStore(), options = {} } = {}) => {
  for (const token of Object.keys(rows)) store.rows.set(token, rows[token]);
  const booted = await bootServer(t, {
    router: router(),
    sessions: { store, transport: bearerTransport() },
    auth,
    ...options,
  });
  return { ...booted, store };
};

// A bare socket, and what reached it: the room's events and the word that
// the connection left.
const peer = async (t, url, headers = {}) => {
  const socket = new WebSocket(url, { protocols: ['wrpc.v2'], headers });
  t.after(() => socket.close());
  const packets = [];
  socket.onmessage = ({ data }) => packets.push(...[].concat(JSON.parse(data)));
  await new Promise((resolve) => (socket.onopen = resolve));
  let n = 0;
  const call = async (method, args = {}, auth = undefined) => {
    const id = `c${++n}`;
    socket.send(JSON.stringify({ type: 'call', id, method, args, auth }));
    await waitFor(() => packets.some((packet) => packet.id === id));
    return packets.find((packet) => packet.id === id);
  };
  const events = (name) => packets.filter((packet) => packet.type === 'event' && packet.name === name);
  const said = () => events('x/said').map((packet) => packet.data);
  const left = () => events('system/rooms-left').map((packet) => packet.data);
  return { call, said, left };
};

// Joined, heard once, ended by `end`; then nothing more is heard.
const silenced = async (booted, socket, end) => {
  const members = () => booted.server.rpc.rooms.count('r');
  booted.server.rpc.to('r').emit('x/said', 'before');
  await waitFor(() => socket.said().length === 1, 'the room is heard');
  await end();
  await waitFor(() => socket.left().length === 1, 'the connection was told it left');
  assert.equal(members(), 0);
  booted.server.rpc.to('r').emit('x/said', 'after');
  await socket.call('p/renew', { token: 'nobody', id: 'nobody' });
  assert.deepEqual(socket.said(), ['before']);
  return socket.left()[0];
};

describe('Context#join: a room the identity of its call holds', () => {
  it('should leave it, and say so, once its subject is revoked', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    assert.equal((await socket.call('p/join', { room: 'r' })).result, true);
    const left = await silenced(booted, socket, () => booted.server.rpc.revoke({ subject: 'u1' }));
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'revoked' });
  });

  it("should leave it at its principal's expiresAt", async (t) => {
    const booted = await boot(t, { rows: { t: { id: 'u1', expiresAt: Date.now() + 400 } } });
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    const left = await silenced(booted, socket, () => timers.setTimeout(10));
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'expired' });
  });

  it('should leave it 403 once a look finds the right taken away', async (t) => {
    const auth = { revalidate: 40, preAuthorize: (context, principal) => principal.role === 'admin' };
    const booted = await boot(t, { auth, rows: { t: { id: 'u1', role: 'admin' } } });
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    const left = await silenced(booted, socket, () => booted.store.rows.set('t', { id: 'u1', role: 'guest' }));
    assert.deepEqual(left, { rooms: ['r'], code: 403, reason: 'forbidden' });
  });

  it('should leave it when the packet credential it was joined with is revoked', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url);
    await socket.call('p/join', { room: 'r' }, 't');
    const left = await silenced(booted, socket, () => booted.server.rpc.revoke({ token: 't' }));
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'revoked' });
  });

  it('should leave it once another user signs in on the connection', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    const left = await silenced(booted, socket, () => socket.call('p/renew', { token: 't2', id: 'u2' }));
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'expired' });
  });

  it('should leave it once a session of another user is restored on the connection', async (t) => {
    const booted = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u2' } } });
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    const left = await silenced(booted, socket, () => socket.call('p/restore', { token: 't2' }));
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'expired' });
  });

  it('should hear nothing a room of another instance says after a revocation there', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const store = new RemoteStore();
    const options = { backplane, instanceId: 'a' };
    const a = await boot(t, { store, options });
    const b = await boot(t, { store, rows: {}, options: { backplane, instanceId: 'b' } });
    const socket = await peer(t, a.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    b.server.rpc.to('r').emit('x/said', 'before');
    await waitFor(() => socket.said().length === 1, "the other instance's emit is heard");
    await b.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => socket.left().length === 1, 'the connection was told it left');
    b.server.rpc.to('r').emit('x/said', 'after');
    await timers.setTimeout(60);
    assert.deepEqual(socket.said(), ['before']);
  });
});

describe('Context#join: an identity no call was admitted as', () => {
  it('should leave a room a public call joined at the expiresAt of the JWT the connection came with', async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    const socket = await peer(t, booted.url, { authorization: `Bearer ${jwt('u1', 400)}` });
    assert.equal((await socket.call('p/open', { room: 'r' })).result, true);
    const left = await silenced(booted, socket, async () => {});
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'expired' });
  });

  it('should leave a room an onConnect hook joined on a JWT once it expires', async (t) => {
    const hooks = {
      onConnect: async (client) => {
        await client.sessionReady;
        client.createContext().join('r');
      },
    };
    const units = {
      p: {
        renew: procedure({
          access: 'public',
          handler: async (context, { token, id }) => context.client.startSession(token, { id }),
        }),
      },
    };
    const { server, url } = await bootServer(t, {
      router: defineRouter(units, { hooks }),
      sessions: { store: new RemoteStore(), transport: bearerTransport() },
      auth: { authenticate },
    });
    const socket = await peer(t, url, { authorization: `Bearer ${jwt('u1', 400)}` });
    await waitFor(() => server.rpc.rooms.count('r') === 1, 'the hook joined once the token was judged');
    const left = await silenced({ server }, socket, async () => {});
    assert.deepEqual(left, { rooms: ['r'], code: 401, reason: 'expired' });
  });

  it('should enter no room for a token the functions do not admit', async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    const socket = await peer(t, booted.url, { authorization: 'Bearer bogus' });
    assert.equal((await socket.call('p/open', { room: 'r' })).result, true);
    await timers.setTimeout(30);
    assert.equal(booted.server.rpc.rooms.count('r'), 0);
    booted.server.rpc.to('r').emit('x/said', 'never');
    await timers.setTimeout(30);
    assert.deepEqual(socket.said(), []);
    assert.deepEqual(socket.left(), [], 'it was never in the room');
  });

  // A second join used to enter at once: the room was "kept" already.
  for (const [verdict, credential] of Object.entries({ no: 'jwt:nobody:0', yes: jwt('u1', 60_000), never: 'hangs' })) {
    it(`should enter a room joined twice no sooner than the token is judged: ${verdict}`, async (t) => {
      const word = Promise.withResolvers();
      const judging = async (context, identity) => {
        if (identity.credential === 'hangs') return new Promise(() => {});
        await word.promise;
        return verdict === 'yes' ? authenticate(context, identity) : null;
      };
      const booted = await boot(t, { auth: { authenticate: judging }, rows: {} });
      const { rpc } = booted.server;
      const socket = await peer(t, booted.url, { authorization: `Bearer ${credential}` });
      const answers = [];
      for (let i = 0; i < 3; i++) answers.push((await socket.call('p/open', { room: 'r' })).result);
      assert.deepEqual(answers, [true, false, false], 'one membership, on its way');
      assert.equal(rpc.rooms.count('r'), 0);
      rpc.to('r').emit('x/said', 'before the verdict');
      word.resolve();
      if (verdict === 'yes') await waitFor(() => rpc.rooms.count('r') === 1);
      else await timers.setTimeout(30);
      rpc.to('r').emit('x/said', 'after it');
      // One socket keeps its order: what the room said is here before the answer
      // to a call made after it. A pause said nothing either way: how long an
      // event takes is the network's.
      await socket.call('p/open', { room: 'another' });
      assert.deepEqual(socket.said(), verdict === 'yes' ? ['after it'] : []);
      assert.equal(rpc.rooms.count('r'), verdict === 'yes' ? 1 : 0);
    });
  }

  it('should refuse a public join on a connection whose session was revoked', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    assert.equal((await socket.call('p/whoami')).result, 'u1');
    await booted.server.rpc.revoke({ token: 't' });
    assert.equal((await socket.call('p/open', { room: 'r' })).result, false);
    assert.equal(booted.server.rpc.rooms.count('r'), 0);
  });
});

describe('Context#join: holds', () => {
  it('should keep a room while another identity on the connection still holds it', async (t) => {
    const booted = await boot(t, { rows: { a: { id: 'uA' }, b: { id: 'uB' } } });
    const socket = await peer(t, booted.url);
    await socket.call('p/join', { room: 'r' }, 'a');
    await socket.call('p/join', { room: 'r' }, 'b');
    await booted.server.rpc.revoke({ token: 'a' });
    await timers.setTimeout(30);
    assert.deepEqual(socket.left(), []);
    assert.equal(booted.server.rpc.rooms.count('r'), 1);
    await booted.server.rpc.revoke({ token: 'b' });
    await waitFor(() => socket.left().length === 1);
    assert.deepEqual(socket.left()[0], { rooms: ['r'], code: 401, reason: 'revoked' });
  });

  it('should hold the rooms of three hundred joins once', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    for (let i = 0; i < 300; i++) await socket.call('p/join', { room: `r${i % 10}` });
    const client = [...booted.server.rpc.clients][0];
    assert.equal(client.authState.feeds.size, 1);
    assert.equal(client.rooms.size, 10);
  });

  it('should fold the holds a renewed credential brought together, and leave all their rooms at once', async (t) => {
    const booted = await boot(t, { auth: { authenticate, revalidate: 0 }, rows: {} });
    const socket = await peer(t, booted.url);
    const renewed = jwt('u1', 60_000);
    await socket.call('p/join', { room: 'r1' }, jwt('u1', 300));
    await socket.call('p/join', { room: 'r2' }, renewed);
    const client = [...booted.server.rpc.clients][0];
    assert.equal(client.authState.feeds.size, 2, 'one hold for each credential');
    await timers.setTimeout(400);
    await socket.call('p/join', { room: 'r3' }, renewed);
    assert.equal(client.authState.feeds.size, 1, 'the first moved to the renewed one, and the two are one');
    assert.deepEqual(socket.left(), []);
    await booted.server.rpc.revoke({ token: renewed });
    await waitFor(() => socket.left().length === 1);
    assert.deepEqual(socket.left()[0].rooms.toSorted(), ['r1', 'r2', 'r3']);
  });

  it('should refuse a hold past maxSubscriptions, and join nothing for it', async (t) => {
    const rows = { a: { id: 'uA' }, b: { id: 'uB' }, c: { id: 'uC' } };
    const booted = await boot(t, { rows, options: { maxSubscriptions: 2 } });
    const socket = await peer(t, booted.url);
    await socket.call('p/join', { room: 'ra' }, 'a');
    await socket.call('p/join', { room: 'rb' }, 'b');
    const refused = await socket.call('p/join', { room: 'rc' }, 'c');
    assert.equal(refused.error.code, 429);
    assert.equal(booted.server.rpc.rooms.count('rc'), 0);
    assert.equal([...booted.server.rpc.clients][0].authState.feeds.size, 2);
  });

  for (const [title, first, second] of [
    ['a room joined for good after a call joined it', 'p/join', 'p/forGood'],
    ['a room a call joins that was joined for good', 'p/forGood', 'p/join'],
  ]) {
    it(`should keep ${title}`, async (t) => {
      const booted = await boot(t);
      const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
      await socket.call(first, { room: 'r' });
      await socket.call(second, { room: 'r' });
      await booted.server.rpc.revoke({ subject: 'u1' });
      await timers.setTimeout(30);
      assert.deepEqual(socket.left(), []);
      assert.equal(booted.server.rpc.rooms.count('r'), 1);
    });
  }

  it('should forget a room left by hand, and say nothing of it later', async (t) => {
    const booted = await boot(t);
    const socket = await peer(t, booted.url, { authorization: 'Bearer t' });
    await socket.call('p/join', { room: 'r' });
    [...booted.server.rpc.clients][0].leave('r');
    await booted.server.rpc.revoke({ subject: 'u1' });
    await timers.setTimeout(30);
    assert.deepEqual(socket.left(), []);
  });

  it('should join for good on a host without auth', async (t) => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const { server, url } = await bootServer(t, {
      router: router(),
      sessions: { store, transport: bearerTransport() },
    });
    const socket = await peer(t, url, { authorization: 'Bearer t' });
    assert.equal((await socket.call('p/join', { room: 'r' })).result, true);
    await server.rpc.revoke({ subject: 'u1' });
    await timers.setTimeout(30);
    assert.deepEqual(socket.left(), []);
    assert.equal(server.rpc.rooms.count('r'), 1);
  });

  it('should join for good on a connection that is nobody', async (t) => {
    const open = defineRouter({
      q: { join: procedure({ access: 'public', handler: (context) => context.join('r') }) },
    });
    const { server, url } = await bootServer(t, { router: open, auth: {} });
    const socket = await peer(t, url);
    assert.equal((await socket.call('q/join')).result, true);
    assert.equal(server.rpc.rooms.count('r'), 1);
    assert.equal([...server.rpc.clients][0].authState.feeds, null, 'nothing is watched');
  });
});

describe('Context#join: the client', () => {
  it("should join again from 'rooms-left' once its refresh renewed the credential", async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    let token = jwt('u1', 400);
    const said = [];
    const client = await connectClient(t, booted.url, {
      credential: () => token,
      refresh: {
        handler: async () => {
          token = jwt('u1', 60_000);
        },
      },
    });
    client.on('unhandled-event', ({ name, data }) => name === 'x/said' && said.push(data));
    const left = [];
    client.on('rooms-left', (data) => {
      left.push(data);
      for (const room of data.rooms) client.call('p/join', { room }).catch(() => {});
    });
    await client.call('p/join', { room: 'r' });
    await waitFor(() => left.length === 1, 'the room was left at the expiry');
    assert.deepEqual(left[0], { rooms: ['r'], code: 401, reason: 'expired' });
    await waitFor(() => booted.server.rpc.rooms.count('r') === 1, 'joined again');
    booted.server.rpc.to('r').emit('x/said', 'again');
    await waitFor(() => said.length === 1, 'heard again');
  });

  it("should leave 'rooms-left' an unhandled event where nobody listens for it", async (t) => {
    const booted = await boot(t);
    const client = await connectClient(t, booted.url, { headers: { authorization: 'Bearer t' } });
    const unhandled = [];
    client.on('unhandled-event', ({ name }) => unhandled.push(name));
    await client.call('p/join', { room: 'r' });
    await booted.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => unhandled.length === 1);
    assert.deepEqual(unhandled, ['system/rooms-left']);
  });

  it('should reach the pages behind a worker', async (t) => {
    const booted = await boot(t);
    const listeners = [];
    const saved = globalThis.self;
    globalThis.self = {
      addEventListener: (type, listener) => listeners.push({ type, listener }),
      location: { protocol: 'http:', host: '127.0.0.1' },
    };
    const proxy = new WrpcClientProxy({ url: booted.url, logger: false });
    t.after(() => {
      proxy.close();
      if (saved === undefined) delete globalThis.self;
      else globalThis.self = saved;
    });
    const worker = {
      postMessage: (data, transfer = []) => {
        for (const { type, listener } of listeners) if (type === 'message') listener({ data, ports: transfer });
      },
    };
    const page = await WrpcClient.connect('ws://page.test', {
      transport: ClientEventTransport,
      worker,
      credential: () => 't',
      heartbeat: false,
      reconnect: false,
    });
    t.after(() => void page.close());
    const left = [];
    page.on('rooms-left', (data) => left.push(data));
    await page.call('p/join', { room: 'r' });
    await booted.server.rpc.revoke({ token: 't' });
    await waitFor(() => left.length === 1, 'the page heard it');
    assert.deepEqual(left[0], { rooms: ['r'], code: 401, reason: 'revoked' });
  });
});
