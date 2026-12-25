'use strict';

// What the lifecycle contract (lifecycle-contract.js) says of hooks that
// behave, this one says of the ones that do not: whatever a hook or a
// handler does, on every carrier a call is answered, its slot comes back and
// nothing is left unhandled — node:test fails a file for a rejection nobody
// took, which is how a process used to go down.
//
// Not a *.test.js. `runHostileHooksContract(carrier)` takes the carriers of
// the lifecycle contract and registers its cases in the caller's `describe`.

const { it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');

const cycle = () => {
  const details = { reason: 'a cycle' };
  details.self = details;
  return details;
};

const never = () => new Promise(() => {});

const hostileRouter = (calls, ran = []) => {
  const endpoint = (name, options) =>
    procedure({
      access: 'public',
      http: { method: 'POST', path: `/life/${name}` },
      onRequest: async (context) => void calls.push(context.client.calls),
      ...options,
    });
  const throws = (options) => async () => {
    throw new WrpcError('Refused', options);
  };
  const seal = async (_context, _head, payload) => `sealed:${payload}`;
  return defineRouter({
    life: {
      // Details JSON has no spelling for.
      bigint: endpoint('bigint', { handler: throws({ code: 400, details: { n: 1n } }) }),
      cycle: endpoint('cycle', { handler: throws({ code: 409, details: cycle() }) }),
      hookedBigint: endpoint('hookedBigint', {
        onSend: async () => {},
        handler: throws({ code: 400, details: { n: 1n } }),
      }),
      bigResult: endpoint('bigResult', { handler: async () => ({ n: 1n }) }),
      // An onSend hook whose word is no JSON, where a packet needs one.
      sealed: endpoint('sealed', { onSend: seal, handler: async () => 'plain' }),
      sealedError: endpoint('sealedError', { onSend: seal, handler: throws({ code: 500 }) }),
      // Statuses HTTP cannot say.
      far: endpoint('far', { handler: throws({ code: 1001 }) }),
      // Hooks that never settle, or do past the deadline of their call.
      stuckValidation: endpoint('stuckValidation', { timeout: 60, preValidation: never, handler: async () => 1 }),
      stuckHandler: endpoint('stuckHandler', { timeout: 60, preHandler: never, handler: async () => 1 }),
      stuckSend: endpoint('stuckSend', { timeout: 60, onSend: never, handler: async () => 1 }),
      late: endpoint('late', {
        timeout: 40,
        preValidation: () => timers.setTimeout(120),
        handler: async () => void ran.push('late'),
      }),
      lateCheck: endpoint('lateCheck', {
        timeout: 40,
        input: (args) => timers.setTimeout(120, args),
        handler: async () => void ran.push('lateCheck'),
      }),
      // Observers that never settle, in front of an answer and behind one.
      stuckObserver: endpoint('stuckObserver', {
        timeout: 30,
        onTimeout: never,
        onError: async (_context, error) => void ran.push(error.code),
        onResponse: never,
        handler: never,
      }),
      quiet: endpoint('quiet', { handler: async () => 'quiet' }),
    },
  });
};

const runHostileHooksContract = (carrier) => {
  const { caseOptions = {} } = carrier;
  const isEndpoint = carrier.via === 'rest';
  // Nobody reads the result: what cannot be written of it is not missed.
  const isUnread = carrier.answers === false;
  const boot = async (t, options = {}) => {
    const calls = [];
    const ran = [];
    const host = await carrier.open(t, { router: hostileRouter(calls, ran), logger: false, ...options });
    // The call is answered so, and the slot it held is free again.
    const answers = async (name, expected) => {
      const outcome = await host.call(name, {});
      if (isUnread && 'value' in expected) expected = { value: undefined };
      assert.deepEqual(outcome, expected, name);
      await waitFor(() => calls.every((held) => held.size === 0), `${name} holds its slot`);
    };
    return { ...host, answers, ran };
  };

  it('should answer an error whose details cannot be written, without them', caseOptions, async (t) => {
    if (carrier.schemas) return;
    const { answers } = await boot(t);
    const codes = { bigint: 400, cycle: 409, hookedBigint: 400 };
    for (const name of Object.keys(codes)) await answers(name, { code: codes[name] });
    if (!isUnread) await answers('bigResult', { code: 500 });
    await answers('quiet', { value: 'quiet' });
  });

  it('should answer 500 where onSend answered no JSON for a packet', caseOptions, async (t) => {
    // The body of an endpoint is the hook's to write, whatever it is.
    if (isEndpoint || carrier.schemas) return;
    const { answers } = await boot(t);
    await answers('sealed', { code: 500 });
    await answers('sealedError', { code: 500 });
    await answers('quiet', { value: 'quiet' });
  });

  it('should answer an error whose code is no status of HTTP', caseOptions, async (t) => {
    if (carrier.schemas || isUnread) return;
    const { answers } = await boot(t);
    await answers('far', { code: isEndpoint ? 500 : 1001 });
    await answers('quiet', { value: 'quiet' });
  });

  it('should hold the hooks of a call to its timeout, and start no handler past it', caseOptions, async (t) => {
    if (carrier.schemas) return;
    const { answers, ran } = await boot(t);
    const names = ['stuckValidation', 'stuckHandler', 'stuckSend', 'late', 'lateCheck'];
    for (const name of names) await answers(name, { code: 408 });
    await answers('quiet', { value: 'quiet' });
    // The hook that was late has settled by now, and nothing followed it.
    await timers.setTimeout(150);
    assert.deepEqual(ran, []);
  });

  it('should answer past observers that never settle, once they had observerTimeout', caseOptions, async (t) => {
    if (carrier.schemas) return;
    for (const observerTimeout of [undefined, 40, 0]) {
      const { answers, ran } = await boot(t, observerTimeout === undefined ? {} : { observerTimeout });
      const started = Date.now();
      await answers('stuckObserver', { code: 408 });
      const took = Date.now() - started;
      const least = 25 + (observerTimeout ?? 1000);
      assert.ok(took >= least && took < least + 900, `${observerTimeout}: answered after ${took} ms`);
      // The ones behind the stuck one are started all the same.
      assert.deepEqual(ran, [408]);
      await answers('quiet', { value: 'quiet' });
    }
  });
};

module.exports = { runHostileHooksContract };
