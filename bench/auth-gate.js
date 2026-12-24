'use strict';

// What the per-call auth gate costs a call in handleRpc
// (src/rpc/dispatcher.js), in process, on a transport that drops what it is
// sent — the dispatch path alone, no socket. Eight cases, one per process:
//
//   no gate              the 3.1 path: `hasSession`, what every host without
//                        `auth` runs — the row that must not move
//   gate, auth: false    a host with `auth` and a procedure that opted out:
//                        the same check behind one cached policy lookup
//   connection identity  `authenticate: 'connection'`, no right asked: the
//                        synchronous verdict on a cached principal
//   one preAuthorize     the default identity, revalidation not due, one
//                        synchronous right: no promise for it
//   async preAuthorize   the same, answered by a promise
//   one authorize        the right behind validation, and `Rights` with it
//   async authorize      the same, answered by a promise
//   packet credential    a session looked up once, presented by every packet
//                        (`auth`), which is taken off it
//
// Run: node bench/auth-gate.js
//
// Measured on Node 24 (2026-12, M-series), in turns with 3bca3b0, the last
// commit whose right read no args: no gate, auth: false and connection
// identity are within 2% of it (2.09, 2.03, 1.85 M calls/s). One right was
// 1.92 M and is 1.67 M for `preAuthorize`, 1.55 M for `authorize`: 60 to
// 120 ns a call for the `extra` its args are read by. It was 1.36 M while
// each such call made every part of an Invocation, its head frozen and its
// input wrapped for nobody — they are made when read (src/lifecycle.js). An
// async right is the price of its promise beside that.

const { bench } = require('./support/harness.js');
const { isolate } = require('./support/isolate.js');
const { Client } = require('../src/rpc/client.js');
const { defineRouter, procedure } = require('../src/rpc/router.js');
const { handleRpc } = require('../src/rpc/dispatcher.js');
const { createAuthGate } = require('../src/auth/gate.js');

const BATCH = 1000;
const ignore = () => {};
const transport = {
  source: 'bench',
  connection: {},
  send: ignore,
  error: ignore,
  close: ignore,
  once: ignore,
  on: ignore,
};

const handler = async () => 'ok';

const routerOf = (auth) => defineRouter({ bench: { echo: procedure({ handler, auth }) } });

const sessions = {
  retryAt: 0,
  lookup: async (token) => ({
    token,
    state: { id: 'u1' },
    ended: false,
    readAt: Date.now(),
    end: ignore,
    onEnd: ignore,
  }),
};

const clientOf = (gate) => {
  const client = new Client(transport, { gate, log: false });
  client.session = { token: 't', state: { id: 'u1' }, ended: false, end: ignore };
  return client;
};

const run = async (label, router, gate, extra = null) => {
  const client = clientOf(gate);
  let id = 0;
  await bench(
    label,
    async () => {
      const calls = [];
      for (let i = 0; i < BATCH; i++) {
        const packet = { type: 'call', id: ++id, method: 'bench/echo', args: {} };
        if (extra !== null) packet.auth = extra;
        calls.push(handleRpc(client, packet, router));
      }
      await Promise.all(calls);
    },
    { opsPerIteration: BATCH },
  );
};

const main = async () => {
  await run('no gate (3.1 session check)', routerOf(undefined), null);
  const optedOut = routerOf(false);
  await run('gate, procedure auth: false', optedOut, createAuthGate({}).prepare(optedOut));
  const connection = routerOf({ authenticate: 'connection' });
  await run('gate, connection identity', connection, createAuthGate({}).prepare(connection));
  const authorized = routerOf(undefined);
  await run('gate, one preAuthorize', authorized, createAuthGate({ preAuthorize: () => true }).prepare(authorized));
  await run(
    'gate, async preAuthorize',
    authorized,
    createAuthGate({ preAuthorize: async () => true }).prepare(authorized),
  );
  await run('gate, one authorize', authorized, createAuthGate({ authorize: () => true }).prepare(authorized));
  await run('gate, async authorize', authorized, createAuthGate({ authorize: async () => true }).prepare(authorized));
  await run('gate, packet credential', authorized, createAuthGate({}, { sessions }).prepare(authorized), 'a-token');
};

if (!isolate(__filename)) main();
