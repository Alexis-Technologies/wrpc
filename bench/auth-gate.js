'use strict';

// What the per-call auth gate costs a call in handleRpc
// (src/rpc/dispatcher.js), in process, on a transport that drops what it is
// sent — the dispatch path alone, no socket. Four cases, one per process:
//
//   no gate              the 3.1 path: `hasSession`, what every host without
//                        `auth` runs — the row that must not move
//   gate, auth: false    a host with `auth` and a procedure that opted out:
//                        the same check behind one cached policy lookup
//   connection identity  `authenticate: 'connection'`, no authorizer: the
//                        synchronous verdict on a cached principal
//   authorize            the default identity, revalidation not due, one
//                        synchronous `authorize` — the promise path
//
// Run: node bench/auth-gate.js
//
// Measured on Node 24 (2026-12, M-series): no gate 2.13 M calls/s against
// 2.24 M on 3.1 — within the run-to-run spread once the new Client fields
// went last in its constructor (in the middle they cost ~3%); auth: false
// 2.13 M; connection identity 1.99 M (-6%); one authorize 1.32 M (-38%: the
// promise path, a microtask per call, the price of a function per call).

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

const clientOf = (gate) => {
  const client = new Client(transport, { gate, log: false });
  client.session = { token: 't', state: { id: 'u1' }, ended: false, end: ignore };
  return client;
};

const run = async (label, router, gate) => {
  const client = clientOf(gate);
  let id = 0;
  await bench(
    label,
    async () => {
      const calls = [];
      for (let i = 0; i < BATCH; i++) {
        const packet = { type: 'call', id: ++id, method: 'bench/echo', args: {} };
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
  await run('gate, one authorize', authorized, createAuthGate({ authorize: () => true }).prepare(authorized));
};

if (!isolate(__filename)) main();
