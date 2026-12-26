'use strict';

// One router for both ends: the thread a call comes to runs everything but
// the handlers, the threads of `cpu` run those.

const { threadId } = require('node:worker_threads');

const { serveWorker, transfer } = require('../../../src/worker/index.js');
const { defineRouter, procedure, tracked, WrpcError } = require('../../../index.js');

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const work = (handler, options = {}) => procedure({ access: 'public', worker: true, handler, ...options });
const seen = { ended: [], cancelled: [], marks: [], admitted: [], callers: [] };

const spin = (ms) => {
  const until = Date.now() + ms;
  while (Date.now() < until);
};

const hooks = [];

const router = defineRouter(
  {
    job: {
      here: procedure({ access: 'public', handler: async () => threadId }),
      where: work(async () => threadId),
      seen: work(async () => seen),
      mark: work(async (_context, { exclusive }) => void seen.marks.push(exclusive)),
      echo: work(async (_context, args) => args),
      types: work(async (_context, args) => ({ at: args.at, kind: args.at?.constructor?.name })),
      whole: work(async (context) => ({
        method: context.method,
        role: context.role,
        callMeta: context.callMeta,
        principal: context.principal,
        state: context.state,
        header: context.meta.headers['x-tenant'],
        bare: Object.getPrototypeOf(context.meta.headers) === null,
        id: context.client.id,
        source: context.client.source,
        data: context.client.data,
        instance: context.server.instanceId,
        request: context.request,
        signal: context.signal instanceof AbortSignal,
        uuid: typeof context.uuid,
      })),
      fail: work(async (_context, { how }) => {
        if (how === 'coded') throw new WrpcError('No', { code: 409, details: { left: 0 } });
        if (how === 'returned') return new WrpcError('No', { code: 409 });
        if (how === 'result') return { fn() {} };
        // As a library does that keeps an object where the text belongs.
        if (how === 'odd') throw Object.assign(new Error('x'), { message: { fn() {} } });
        throw new TypeError('internal words');
      }),
      wait: work(async ({ signal }, { ms }) => {
        const started = Date.now();
        while (Date.now() - started < ms) {
          if (signal.aborted) {
            seen.cancelled.push(signal.reason.code);
            throw signal.reason;
          }
          await pause(5);
        }
        return threadId;
      }),
      timed: work(
        async ({ signal }) => {
          await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
          seen.cancelled.push(signal.reason.code);
        },
        { timeout: 50 },
      ),
      spin: work(
        async (_context, { ms }) => {
          spin(ms);
          return threadId;
        },
        { worker: { exclusive: true } },
      ),
      hog: work(async (_context, { ms }) => {
        await pause(1);
        spin(ms);
        return threadId;
      }),
      stuck: work(async () => spin(600_000), { worker: { exclusive: true }, timeout: 60 }),
      die: work(async () => process.exit(0)),
      moved: work(async (_context, { size }) => {
        const bytes = new Uint8Array(size).fill(1);
        return transfer({ bytes }, [bytes.buffer]);
      }),
      checked: work(async (_context, args) => args, {
        input: (args) => {
          if (typeof args.n !== 'number') throw new Error('n must be a number');
          return { n: args.n };
        },
      }),
      file: procedure({ access: 'public', worker: { file: require.resolve('./handler.js'), name: 'triple' } }),
    },
    session: {
      start: work(async ({ client }) => {
        const isNew = await client.startSession('token-1', { id: 'ada', visits: 0 });
        return { isNew, state: { ...client.session.state } };
      }),
      visit: procedure({
        worker: true,
        handler: async ({ session }) => {
          session.state.visits++;
          session.state.last = 'here';
          delete session.state.last;
          return session.state.visits;
        },
      }),
      end: procedure({
        worker: true,
        handler: async (context) => [await context.client.finalizeSession(), context.session],
      }),
      // The state itself, wherever a handler puts an object.
      give: procedure({
        worker: true,
        handler: async ({ client, session: { state } }, { how }) => {
          if (how === 'event') return client.sendEvent('room/tick', { state });
          if (how === 'error') throw new WrpcError('No', { code: 409, details: { state } });
          return how === 'nested' ? { list: [state] } : state;
        },
      }),
      who: procedure({
        worker: true,
        handler: async ({ principal, session }) => {
          seen.callers.push(principal?.id);
          return { principal, isOwn: principal === session?.state };
        },
      }),
      // The state it began with, written to once its client is somebody else.
      swap: procedure({
        worker: true,
        handler: async ({ client, principal, session: { state } }, { token, id }) => {
          const isOther = id ? await client.startSession(token, { id, visits: 1 }) : await client.restoreSession(token);
          state.visits = 99;
          delete state.id;
          if (principal !== null) principal.late = true;
          return isOther;
        },
      }),
      late: procedure({
        worker: true,
        handler: async ({ client, session: { state } }) => {
          await client.ask('room/name', {});
          state.visits = 99;
        },
      }),
      count: procedure({ worker: true, handler: async ({ principal }) => void principal.visits++ }),
    },
    room: {
      join: work(async ({ client }, { room }) => {
        const isNew = await client.join(room);
        return { isNew, rooms: [...client.rooms], in: client.in(room) };
      }),
      leave: work(async ({ client }, { room }) => {
        const isLeft = await client.leave(room);
        return { isLeft, rooms: [...client.rooms] };
      }),
      say: work(async ({ client, server }, { room, text }) => ({
        others: await server.to(room).except(client).emit('room/said', { text }),
        all: await server.broadcast('room/said', { text: `${text}!` }),
        one: await server.sendTo(client.id, 'room/said', { text: `${text}?` }),
      })),
      ask: work(async ({ client, server }, { room }) => ({
        one: await client.ask('room/name', { who: 'you' }),
        all: (await server.to(room).ask('room/name', { who: 'all' })).answers,
      })),
      emit: work(async ({ client }, { count }) => {
        for (let n = 0; n < count; n++) client.sendEvent('room/tick', n);
        return 'after';
      }),
      watch: work(async (context) => {
        const { signal } = context.watch((principal) => seen.admitted.push(principal));
        signal.addEventListener('abort', () => seen.ended.push(signal.reason.name));
        return 'watching';
      }),
      brief: work(async (context) => {
        const { signal, release } = context.watch();
        release();
        return signal.aborted;
      }),
      emits: { said: {}, tick: {}, name: {} },
      on: { note: work(async ({ client }, data) => client.sendEvent('room/tick', data)) },
    },
    feed: {
      count: work(async function* (_context, { to }, { lastEventId }) {
        const from = lastEventId ? Number(lastEventId) + 1 : 1;
        for (let n = from; n <= to; n++) yield tracked(n, { n, threadId });
      }),
      forever: work(async function* ({ signal }) {
        try {
          for (let n = 0; ; n++) {
            seen.sent = n;
            yield n;
            if (signal.aborted) return;
          }
        } finally {
          seen.ended.push('forever');
        }
      }),
      fails: work(async function* () {
        yield 1;
        throw new WrpcError('Enough', { code: 429 });
      }),
      dies: work(async function* () {
        yield 1;
        await pause(20);
        process.exit(0);
      }),
      none: work(async () => 7, { kind: 'subscription' }),
      mine: procedure.subscription({
        worker: true,
        handler: async function* ({ session: { state } }) {
          yield state;
          yield tracked(1, { state });
        },
      }),
    },
    file: {
      up: work(async ({ client }, { id }) => {
        const stream = await client.getStream(id);
        let size = 0;
        for await (const chunk of stream) size += chunk.length;
        return { size, name: stream.name, threadId };
      }),
      refuse: work(async ({ client }, { id }) => {
        const stream = await client.getStream(id);
        await stream.terminate('Not this one', 415);
        return 'refused';
      }),
      down: work(async ({ client }, { size }) => {
        const stream = await client.createStream('down', size);
        void stream.writeAll(new Uint8Array(size).fill(7)).then((isWhole) => {
          seen.whole = isWhole;
          stream.end();
        });
        return { id: stream.id };
      }),
    },
    http: {
      made: work(
        async ({ http }, { params }) => {
          http.setHeader('x-made-by', 'a thread');
          http.status(201);
          return { id: params.id, method: http.method };
        },
        { http: { method: 'POST', path: '/made/:id' } },
      ),
    },
  },
  {
    hooks: {
      onRequest: async (context, ...rest) => {
        for (const hook of hooks) await hook(context, ...rest);
      },
    },
  },
);

module.exports = serveWorker({ router, logger: false });
module.exports.router = router;
module.exports.hooks = hooks;
module.exports.seen = seen;
