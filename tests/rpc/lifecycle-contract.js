'use strict';

// One lifecycle, every carrier: the same call has to pass the same phases,
// in the same order, with the same arguments, whichever way it came — a
// WebSocket, one POST or a batch of them, an endpoint, an event stream, a
// worker's port, WebTransport, a peer, a broker, a typed payload. What
// depends on the carrier is in `extra`, and nowhere else.
//
// Not a *.test.js. `runLifecycleContract(carrier)` registers its cases in
// the caller's `describe`; a carrier is `{ open(t, options), rest?, format?,
// bytes?, unknown?, answers? }` (`answers: false`: nobody reads the result),
// where `open` boots a host with `options` — a router, hooks —
// and answers `{ call, broken?, cancel? }`:
//
//   call(name, body, options)  → { value } or { code }, the caller's view
//   broken(name)               → the same, for a payload that is not JSON
//   cancel(name)               → { settled, cancel() } of a call in flight

const { it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');

const coded = (message, code) => Object.assign(new Error(message), { code, expose: true });

// What a phase was handed, as data: one entry of the trace.
const RECORD = {
  onRequest: (context, head, extra) => [head.type, head.method, Object.keys(head), 'args' in head, extra.via],
  preParsing: (context, raw, extra) => [
    raw === null || typeof raw === 'string' || raw instanceof Uint8Array,
    extra.format,
    extra.part,
  ],
  preValidation: (context, args) => [args.body],
  preHandler: (context, args) => [args.body],
  preSerialization: (context, result, extra) => [result, extra.part],
  onSend: (context, head, payload, extra) => [head.error?.code ?? null, typeof payload, extra.part],
  onResponse: (context, head, extra) => [head.error?.code ?? null, extra.result ?? null],
  onRequestAbort: (context, head) => [head.error.code],
  onError: (context, error) => [error.code],
  onTimeout: (context, error) => [error.code],
};

/** Hooks that write every phase into `trace`, as the host's level or any other. */
const recorder = (trace) => {
  const hooks = {};
  for (const phase of Object.keys(RECORD)) {
    hooks[phase] = async (...args) => void trace.push([phase, ...RECORD[phase](...args)]);
  }
  return hooks;
};

const OFF = Object.fromEntries(Object.keys(RECORD).map((phase) => [phase, false]));

// Every procedure is an endpoint too, so its args are `{ params, query,
// body }` on every carrier — which is what the mapping promises.
const lifecycleRouter = ({ input, output } = {}) => {
  const endpoint = (name, options) =>
    procedure({ access: 'public', http: { method: 'POST', path: `/life/${name}` }, ...options });
  const check = (args) => {
    if (typeof args.body?.n !== 'number') throw new Error('body.n must be a number');
  };
  return defineRouter({
    life: {
      echo: endpoint('echo', {
        input: input ?? check,
        ...(output ? { output } : {}),
        handler: async (_context, { body }) => ({ n: body.n }),
      }),
      guarded: endpoint('guarded', { access: 'session', handler: async () => 'never' }),
      fail: endpoint('fail', {
        handler: async () => {
          throw coded('Boom', 418);
        },
      }),
      slow: endpoint('slow', { timeout: 20, handler: async () => timers.setTimeout(300, 'late', { ref: false }) }),
      text: endpoint('text', { handler: async () => 'plain' }),
      nothing: endpoint('nothing', { handler: async () => null }),
      file: endpoint('file', { handler: async () => ({ bytes: Uint8Array.of(1, 2, 3) }) }),
      // Waits for whoever gives it up.
      hang: endpoint('hang', {
        handler: (context) => new Promise((resolve) => context.signal.addEventListener('abort', () => resolve('gone'))),
      }),
      quiet: endpoint('quiet', { ...OFF, handler: async () => 'quiet' }),
    },
  });
};

const over = (trace) => trace.some(([phase]) => phase === 'onResponse' || phase === 'onRequestAbort');

const runLifecycleContract = (carrier) => {
  const { via = 'packet', part = 'args', format = 'json', caseOptions = {} } = carrier;
  const request = (name) => [
    'onRequest',
    'call',
    `${carrier.unit ?? 'life'}/${name}`,
    ['type', 'id', 'method', 'meta'],
    false,
    via,
  ];
  const parsing = ['preParsing', true, format, part];
  const plain = ['preParsing', true, 'json', part];
  const failed = (code) => [
    ['onError', code],
    ['onSend', code, 'string', 'error'],
    ['onResponse', code, null],
  ];

  const boot = async (t) => {
    const trace = [];
    const router = lifecycleRouter(carrier.schemas);
    const host = await carrier.open(t, { router, hooks: recorder(trace), logger: false });
    trace.length = 0;
    return { ...host, trace };
  };
  // The trace of one call, once it is over: onResponse runs behind the answer.
  const traced = async (host, outcome, expected, trace) => {
    const settled = await outcome;
    if (carrier.answers === false && 'value' in expected) expected = { value: undefined };
    await waitFor(() => over(host.trace), 'the call was never over for its hooks');
    assert.deepEqual(settled, expected);
    assert.deepEqual(host.trace, trace);
    host.trace.length = 0;
  };

  it('should run every phase of a call in order, each handed the same everywhere', caseOptions, async (t) => {
    const host = await boot(t);
    const body = { n: 1 };
    await traced(host, host.call('echo', body), { value: { n: 1 } }, [
      request('echo'),
      parsing,
      ['preValidation', body],
      ['preHandler', body],
      ['preSerialization', { n: 1 }, 'result'],
      ['onSend', null, 'string', 'result'],
      ['onResponse', null, { n: 1 }],
    ]);
  });

  it('should pass a failure through onError, onSend and onResponse wherever it happens', caseOptions, async (t) => {
    const host = await boot(t);
    // A payload its schema writes is held to it where it is read.
    if (!carrier.schemas) {
      const wrong = { n: 'x' };
      const trace = [request('echo'), plain, ['preValidation', wrong], ...failed(400)];
      await traced(host, host.call('echo', wrong), { code: 400 }, trace);
    }
    await traced(host, host.call('guarded', {}), { code: 403 }, [request('guarded'), ...failed(403)]);
    await traced(host, host.call('fail', {}), { code: 418 }, [
      request('fail'),
      plain,
      ['preValidation', {}],
      ['preHandler', {}],
      ...failed(418),
    ]);
    await traced(host, host.call('slow', {}), { code: 408 }, [
      request('slow'),
      plain,
      ['preValidation', {}],
      ['preHandler', {}],
      ['onTimeout', 408],
      ...failed(408),
    ]);
  });

  it('should run the hooks of the host for a method that does not exist', caseOptions, async (t) => {
    if (carrier.unknown === false) return;
    const host = await boot(t);
    await traced(host, host.call('nobody', {}), { code: 404 }, [request('nobody'), ...failed(404)]);
  });

  it('should answer 400 to a payload that does not parse, after onRequest and preParsing', caseOptions, async (t) => {
    const host = await boot(t);
    if (!host.broken) return;
    await traced(host, host.broken('echo'), { code: 400 }, [request('echo'), plain, ...failed(400)]);
  });

  it('should shape and send a string and a null like any other result', caseOptions, async (t) => {
    const host = await boot(t);
    const passed = (name, result) => [
      request(name),
      plain,
      ['preValidation', {}],
      ['preHandler', {}],
      ['preSerialization', result, 'result'],
      ['onSend', null, 'string', 'result'],
      ['onResponse', null, result],
    ];
    await traced(host, host.call('text', {}), { value: 'plain' }, passed('text', 'plain'));
    await traced(host, host.call('nothing', {}), { value: null }, passed('nothing', null));
  });

  it('should hand onSend the frame of a result that holds bytes', caseOptions, async (t) => {
    if (carrier.bytes === false) return;
    const host = await boot(t);
    const bytes = Uint8Array.of(1, 2, 3);
    await traced(host, host.call('file', {}), { value: { bytes } }, [
      request('file'),
      plain,
      ['preValidation', {}],
      ['preHandler', {}],
      ['preSerialization', { bytes }, 'result'],
      ['onSend', null, 'object', 'result'],
      ['onResponse', null, { bytes }],
    ]);
  });

  it('should end a call that is given up with onRequestAbort, and nothing else', caseOptions, async (t) => {
    const host = await boot(t);
    if (!host.cancel) return;
    const { settled, cancel } = host.cancel('hang');
    await waitFor(() => host.trace.some(([phase]) => phase === 'preHandler'));
    await timers.setImmediate();
    cancel();
    await settled;
    await waitFor(() => over(host.trace));
    await timers.setTimeout(20);
    assert.deepEqual(host.trace, [
      request('hang'),
      plain,
      ['preValidation', {}],
      ['preHandler', {}],
      ['onRequestAbort', 499],
    ]);
  });

  it('should run no phase its procedure took back with false', caseOptions, async (t) => {
    const host = await boot(t);
    assert.deepEqual(await host.call('quiet', {}), { value: carrier.answers === false ? undefined : 'quiet' });
    await timers.setTimeout(20);
    assert.deepEqual(host.trace, []);
  });
};

/** `{ value }` or `{ code }`: what a call came to, as its caller sees it. */
const outcomeOf = (promise) =>
  promise.then(
    (value) => ({ value }),
    (error) => ({ code: error.code }),
  );

/** The carrier's `call` and `cancel` over a WrpcClient. */
const overClient = (client) => {
  const argsOf = (body) => ({ params: {}, query: {}, body });
  return {
    call: (name, body) => outcomeOf(client.call(`life/${name}`, argsOf(body))),
    cancel: (name) => {
      const controller = new AbortController();
      const settled = outcomeOf(client.call(`life/${name}`, argsOf({}), { signal: controller.signal }));
      return { settled, cancel: () => controller.abort() };
    },
  };
};

module.exports = { runLifecycleContract, lifecycleRouter, recorder, outcomeOf, overClient };
