'use strict';

// What one logout costs an instance that holds many connections: every
// revocation is compared with every session and every packet credential the
// instance knows (`#revokeHere` in src/rpc/core.js), and the loop does
// nothing else meanwhile. The hash of a token is computed once per holder
// (`tokenHashOf` in src/rpc/sessions.js): the first revocation after the
// connections came pays for the hashes, the ones after it for the walk.
//
//   packet credential    one JWT-sized token per connection, in its packets
//   connection session   one session per connection
//   recheck              `RpcServer#recheck` of a subject no connection here is:
//                        what every instance pays for a recheck said elsewhere
//
// Run: node bench/revocation.js
//
// Measured on Node 24 (2026-12, M-series), 50,000 connections: 47-60 ms for
// every logout while each packet credential was hashed again for it; now
// 13.8 ms once the hashes are there (73 ms for the first), and 11.6 ms over
// connection sessions — what reading 50,000 connections from memory costs.
// A recheck of a subject no connection here is cost a promise and a Set per
// connection, and made the gate's memory of one that had none: 47 ms (65 for
// the first) over 50,000 connection sessions; a walk that allocates nothing
// now (`holds` in src/auth/gate.js), 16 ms — a revocation's walk.

const { Emitter } = require('../src/utils.js');
const { isolate, selected } = require('./support/isolate.js');
const { RpcServer, defineRouter, procedure } = require('../index.js');
const { bearerTransport } = require('../src/auth/index.js');

const CONNECTIONS = 50_000;
const LOGOUTS = 20;
const PADDING = 'x'.repeat(800);

class Transport extends Emitter {
  constructor() {
    super();
    this.connection = {};
    this.kind = 'ws';
    this.source = 'bench';
    this.headers = {};
    this.revision = 2;
  }

  write() {
    return true;
  }

  send() {}
  error() {}
  close() {}
}

const run = async (label, admit, act = (rpc, i) => rpc.sessionFinalized(`nobody-${i}`)) => {
  if (!selected(label)) return;
  const rows = new Map();
  const store = { get: async (token) => rows.get(token) ?? null, set: async () => true, delete: async () => {} };
  const router = defineRouter({ bench: { echo: procedure({ handler: async () => 'ok' }) } });
  const rpc = new RpcServer({ router, logger: false, sessions: { store, transport: bearerTransport() }, auth: {} });
  const policy = rpc.authGate.policyFor(rpc.router, rpc.router.getProcedure('bench', '*', 'echo'));
  for (let i = 0; i < CONNECTIONS; i++) {
    const token = `${PADDING}${i}`;
    rows.set(token, { id: `u${i}` });
    await admit(rpc, rpc.attach(new Transport()), policy, token);
  }
  const held = [];
  for (let i = 0; i < LOGOUTS; i++) {
    const started = performance.now();
    await act(rpc, i);
    held.push(performance.now() - started);
  }
  const first = held[0];
  const rest = held.slice(1).sort((a, b) => a - b);
  console.log(
    `${label.padEnd(24)} first ${first.toFixed(1)} ms, then median ${rest[rest.length >> 1].toFixed(1)} ms ` +
      `(max ${rest.at(-1).toFixed(1)})`,
  );
};

const main = async () => {
  await run('packet credential', (rpc, client, policy, token) => rpc.authGate.check(client, {}, policy, token));
  await run('connection session', async (rpc, client, policy, token) => {
    await client.restoreSession(token);
    return rpc.authGate.check(client, {}, policy);
  });
  await run(
    'recheck',
    async (rpc, client, policy, token) => {
      await client.restoreSession(token);
      return rpc.authGate.check(client, {}, policy);
    },
    (rpc, i) => rpc.recheck({ subject: `nobody-${i}` }),
  );
};

if (!isolate(__filename)) main();
