'use strict';

// The rights of a call (`auth.preAuthorize`) are asked the same way whichever
// carrier it came over: at the same stage, with the same arguments, and with
// the same answer to a function that refuses, throws or answers garbage.
//
// Not a *.test.js. `runRightsContract(carrier)` takes the carriers of the
// lifecycle contract (lifecycle-contract.js) and registers its cases in the
// caller's `describe`. The caller is somebody on each of them by the session
// its `onConnect` hook gives it: how a carrier brings a credential is the
// business of tests/rpc/auth-carriers.test.js.

const { it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');

const ADA = Object.freeze({ id: 'ada' });
const signIn = (client) => void (client.session = { token: 't', state: ADA, ended: false });

const check = (args) => {
  if (typeof args.body?.n !== 'number') throw new Error('body.n must be a number');
};

// `other` is a unit of its own with a preParsing hook: a router that has one
// anywhere reads every message with its payloads left as text.
const rightsRouter = (ran, { input, output } = {}, isRaw = false) => {
  const endpoint = (name, options) =>
    procedure({
      http: { method: 'POST', path: `/life/${name}` },
      auth: { authz: { action: name } },
      input: input ?? check,
      ...(output ? { output } : {}),
      handler: async (_context, { body }) => {
        ran.push(name);
        return { n: body.n };
      },
      ...options,
    });
  const quiet = procedure({ access: 'public', handler: async () => 'quiet' });
  const units = { life: { echo: endpoint('echo'), quiet } };
  if (isRaw) units.other = { any: procedure({ access: 'public', preParsing: async () => {}, handler: async () => 1 }) };
  return defineRouter(units);
};

const runRightsContract = (carrier) => {
  const { caseOptions = {} } = carrier;
  const boot = async (t, auth, { isRaw = false } = {}) => {
    const ran = [];
    const router = rightsRouter(ran, carrier.schemas, isRaw);
    const host = await carrier.open(t, { router, hooks: { onConnect: signIn }, auth, logger: false });
    return { ...host, ran };
  };
  const succeeds = (n) => ({ value: carrier.answers === false ? undefined : { n } });

  it('should hand preAuthorize the principal, the authz and, by extra, the whole args', caseOptions, async (t) => {
    for (const isRaw of [false, true]) {
      const asked = [];
      const preAuthorize = (context, principal, authz, extra) => {
        asked.push([context.method, principal, authz, extra.args.body, extra.via]);
        return extra.args.body.n > 0;
      };
      const { call, ran } = await boot(t, { preAuthorize }, { isRaw });
      assert.deepEqual(await call('echo', { n: 1 }), succeeds(1));
      assert.deepEqual(await call('echo', { n: -1 }), { code: 403 });
      const word = (n) => [`${carrier.unit ?? 'life'}/echo`, ADA, { action: 'echo' }, { n }, carrier.via ?? 'packet'];
      assert.deepEqual(asked, [word(1), word(-1)], `isRaw: ${isRaw}`);
      assert.deepEqual(ran, ['echo']);
    }
  });

  it('should refuse a caller before its payload is parsed, unless preAuthorize reads it', caseOptions, async (t) => {
    const blind = await boot(t, { preAuthorize: () => false }, { isRaw: true });
    if (!blind.broken) return;
    assert.deepEqual(await blind.broken('echo'), { code: 403 });
    const reads = await boot(t, { preAuthorize: (_context, _principal, _authz, extra) => extra.args.body.n > 0 });
    assert.deepEqual(await reads.broken('echo'), { code: 400 });
    assert.deepEqual([...blind.ran, ...reads.ran], []);
  });

  it('should allow by true alone, and answer an error of its own as it was thrown', caseOptions, async (t) => {
    const throws = (error) => () => {
      throw error;
    };
    const words = [
      [() => true, succeeds(1)],
      [async () => true, succeeds(1)],
      [() => undefined, { code: 403 }],
      [() => 'yes', { code: 403 }],
      [async () => 1, { code: 403 }],
      [throws(new Error('a bug')), { code: 403 }],
      [async () => Promise.reject(new Error('a bug')), { code: 403 }],
      [throws(new WrpcError('No such record', { code: 404 })), { code: 404 }],
    ];
    for (const [preAuthorize, expected] of words) {
      const { call, ran } = await boot(t, { preAuthorize });
      assert.deepEqual(await call('echo', { n: 1 }), expected, String(preAuthorize));
      assert.equal(ran.length, 'value' in expected ? 1 : 0);
    }
  });
};

module.exports = { runRightsContract, signIn };
