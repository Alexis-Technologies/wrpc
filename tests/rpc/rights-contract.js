'use strict';

// The rights of a call (`auth.preAuthorize`, `auth.authorize`) are asked the
// same way whichever carrier it came over: at the same stage, with the same
// arguments, and with the same answer to a function that refuses, throws,
// hangs or answers garbage.
//
// Not a *.test.js. `runRightsContract(carrier)` takes the carriers of the
// lifecycle contract (lifecycle-contract.js) and registers its cases in the
// caller's `describe`. The caller is somebody on each of them by the session
// its `onConnect` hook gives it: how a carrier brings a credential is the
// business of tests/rpc/auth-carriers.test.js.

const { it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');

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
  const http = { method: 'POST', path: '/life/quiet' };
  const quiet = procedure({ access: 'public', http, handler: async () => 'quiet' });
  const units = { life: { echo: endpoint('echo'), short: endpoint('short', { timeout: 60 }), quiet } };
  if (isRaw) units.other = { any: procedure({ access: 'public', preParsing: async () => {}, handler: async () => 1 }) };
  return defineRouter(units);
};

const runRightsContract = (carrier) => {
  const { caseOptions = {} } = carrier;
  const boot = async (t, auth, { isRaw = false, hooks = {} } = {}) => {
    const ran = [];
    const router = rightsRouter(ran, carrier.schemas, isRaw);
    const host = await carrier.open(t, { router, hooks: { onConnect: signIn, ...hooks }, auth, logger: false });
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
      // Nobody knows: refused, and worth another try.
      [throws(new Error('a bug')), { code: 503 }],
      [async () => Promise.reject(new Error('a bug')), { code: 503 }],
      [throws(Object.assign(new Error('gRPC UNAVAILABLE'), { code: 14 })), { code: 503 }],
      [async () => Promise.reject(new DOMException('late', 'TimeoutError')), { code: 503 }],
      [throws(new WrpcError('No such record', { code: 404 })), { code: 404 }],
    ];
    for (const [word, expected] of words) {
      for (const stage of ['preAuthorize', 'authorize']) {
        const { call, ran } = await boot(t, { [stage]: word });
        assert.deepEqual(await call('echo', { n: 1 }), expected, `${stage}: ${word}`);
        assert.equal(ran.length, 'value' in expected ? 1 : 0);
      }
    }
  });

  it(
    'should ask authorize between validation and preHandler, with the args as they were validated',
    caseOptions,
    async (t) => {
      const order = [];
      const asked = [];
      // A batch carries another call beside the one that is asked about.
      const said = (name) => async (context) => void (context.method.endsWith('/echo') && order.push(name));
      const authorize = async (context, principal, authz, args, extra) => {
        order.push('authorize');
        asked.push([principal, authz, args.body, extra.args === args]);
        context.state.record = { owner: principal.id };
        return args.body.n > 0;
      };
      const preAuthorize = () => order.push('preAuthorize') > 0;
      const hooks = { preValidation: said('preValidation'), preHandler: said('preHandler') };
      const { call, ran } = await boot(t, { preAuthorize, authorize }, { hooks });
      assert.deepEqual(await call('echo', { n: 1 }), succeeds(1));
      assert.deepEqual(order, ['preAuthorize', 'preValidation', 'authorize', 'preHandler']);
      order.length = 0;
      assert.deepEqual(await call('echo', { n: -1 }), { code: 403 });
      assert.deepEqual(order, ['preAuthorize', 'preValidation', 'authorize']);
      if (!carrier.schemas) {
        order.length = 0;
        assert.deepEqual(await call('echo', { n: 'x' }), { code: 400 });
        assert.deepEqual(order, ['preAuthorize', 'preValidation'], 'args that do not hold are asked about by nobody');
      }
      const word = (n) => [ADA, { action: 'echo' }, { n }, true];
      assert.deepEqual(asked, [word(1), word(-1)]);
      assert.deepEqual(ran, ['echo']);
    },
  );

  it('should hold an authorize that never answers to the timeout of its call', caseOptions, async (t) => {
    const calls = [];
    const authorize = (context) => {
      calls.push(context.client.calls);
      return new Promise(() => {});
    };
    const { call, ran } = await boot(t, { authorize });
    assert.deepEqual(await call('short', { n: 1 }), { code: 408 });
    await waitFor(() => calls.every((held) => held.size === 0), 'the call gave its slot back');
    assert.deepEqual(await call('quiet', {}), { value: carrier.answers === false ? undefined : 'quiet' });
    assert.deepEqual(ran, []);
  });
};

module.exports = { runRightsContract, signIn };
