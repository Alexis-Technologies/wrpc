import { expectAssignable, expectError, expectType } from 'tsd';
import { MessagePort, Worker } from 'node:worker_threads';

import { MemorySessionStore, RpcServer, Server, WrpcClient, connect, defineRouter, procedure } from '../index.js';
import {
  ClientEventTransport,
  ClientWorkerTransport,
  WrpcClientProxy,
  createWorkers,
  isWorkerPool,
  serveWorker,
  transfer,
  WorkerError,
} from '../src/worker/index.js';
import { fastify } from 'fastify';
import { wrpcFastify } from '../src/adapters/fastify.js';
import { MemoryBackplane } from '../src/scaling/index.js';
import type {
  WrpcClientProxyOptions,
  WrpcClientProxySharedOptions,
  WorkerContext,
  WorkerEntry,
  WorkerPool,
  WorkerPoolLike,
  RemoteWorkerPool,
  Workers,
  WorkerListen,
  WorkerPoolStats,
  WorkerShared,
  WorkerTicket,
} from '../src/worker/index.js';

const router = defineRouter({ math: { add: procedure({ access: 'public', handler: async () => 1 }) } });

const threads = createWorkers(
  {
    cpu: {
      file: new URL('file:///cpu.js'),
      size: 3,
      concurrency: 8,
      queue: { size: 10, timeout: 5000 },
      restart: { min: 1 },
    },
    own: { spawn: (slot) => new Worker(`/thread-${slot}.js`) },
    here: serveWorker({ rpc: new RpcServer({ router }) }),
    mine: {
      claim: async () => ({ link: null, release() {}, overdue() {} }),
      start: async () => {},
      close: async () => {},
    },
  },
  { logger: false },
);
expectType<Workers>(threads);
expectType<Promise<Workers>>(threads.start());
expectType<Promise<void>>(threads.close({ drain: 1000 }));
expectType<Promise<void>>(threads.restart('cpu', { drain: 1000 }));
expectType<boolean>(threads.healthy);
expectType<Array<string>>(threads.groups);
expectAssignable<RpcServer>(new RpcServer({ router, ...threads.shared }));
createWorkers(
  { web: { file: '/web.js' } },
  { sessions: new MemorySessionStore(), backplane: new MemoryBackplane(), instanceId: 'app', telemetry: { api: {} } },
);
createWorkers({ web: { file: '/web.js' } }, { generateId: () => 'ulid' });
expectError(createWorkers({ web: { file: '/web.js' } }, { generateId: () => 7 }));
expectError(createWorkers({ web: { file: '/web.js' } }, { session: null }));
serveWorker((host) => {
  expectType<WorkerShared | null>(host.shared);
  expectType<WorkerListen | null>(host.listen);
  return new Server({ router, workers: host.workers, ...host.listen, ...host.shared });
});
serveWorker(async (host) => {
  const app = fastify();
  await app.register(wrpcFastify, { router, workers: host.workers, ...host.shared });
  const { wrpc: rpc } = app as unknown as { wrpc: RpcServer };
  return { rpc, listen: () => app.listen({ ...host.listen }), close: () => app.close() };
});
createWorkers({
  web: { file: '/web.js', listen: { port: 8000, host: '::' } },
  more: { file: '/', listen: { ports: [1] } },
});
expectError(createWorkers({ web: { file: '/web.js', listen: { port: 1, ports: [1] } } }));
expectError(createWorkers({ web: { file: '/web.js', listen: {} } }));
expectType<boolean>(threads.pool('cpu').listens);
expectType<number | undefined>(threads.pool('cpu').threads[0]?.address?.port);
expectType<number | undefined>(threads.pool('cpu').threads[0]?.eventLoop?.utilization);
new Server({ router, port: 8000, reusePort: true });
expectType<WorkerPool>(threads.pool('cpu'));
expectType<WorkerPoolStats>(threads.pool('cpu').stats);
expectType<Promise<WorkerTicket>>(threads.pool('cpu').claim({ use: 'feed', signal: new AbortController().signal }));
threads.on('spawn', ({ group, slot, worker }) => {
  expectType<string>(group);
  expectType<number>(slot);
  expectType<Worker | MessagePort | null>(worker);
});
threads.on('lost', ({ failures, error }) => {
  expectType<number>(failures);
  expectType<Error | null>(error);
});
expectError(createWorkers({ cpu: { file: '/cpu.js', sise: 3 } }));
expectError(threads.pool('cpu').claim({ use: 'lunch' }));

expectType<WorkerEntry>(serveWorker({ router, onStop: async () => {} }));
expectType<WorkerEntry>(serveWorker((host) => new Server({ router, port: 8000 + host.slot })));
expectType<WorkerEntry>(serveWorker(async (host) => ({ router, instanceId: host.group })));
expectType<WorkerEntry>(serveWorker(() => ({ listen: () => {}, close: async () => {} })));

const value: unknown = null;
if (isWorkerPool(value)) expectType<WorkerPoolLike>(value);
expectAssignable<Error>(new WorkerError('x', { cause: new Error('y') }));
expectType<'ALX_ERR_WORKER_START'>(new WorkerError('x').code);

void connect('worker://cpu', {
  transport: ClientWorkerTransport,
  workers: threads,
  mode: 'stateless',
  requestTimeout: 100,
});
serveWorker((host) => {
  void connect('worker://cpu', { transport: ClientWorkerTransport, workers: host.workers, session: { id: 'web' } });
  expectType<RemoteWorkerPool>(host.workers.pool('cpu'));
  return { router };
});
void new ClientWorkerTransport('worker://cpu').open({ workers: threads });

procedure({
  worker: { group: 'cpu', exclusive: true },
  handler: async (context, { id }) => {
    expectType<WorkerContext>(context);
    expectType<Promise<boolean>>(context.join('r'));
    if (context.client === null || context.server === null) return null;
    expectType<Promise<number>>(context.server.to('r').except(context.client).emit('a/b', id));
    const stream = await context.client.createStream('x', 1);
    expectType<string>(stream.id);
    const bytes = new Uint8Array(8);
    return transfer({ bytes }, [bytes.buffer]);
  },
});
procedure({ worker: true, handler: async (context) => context.session?.state });
procedure({ worker: { file: '/resize.js', name: 'resize' }, access: 'public', timeout: 100 });
procedure.subscription({ worker: { file: '/feed.js' } });
procedure({ handler: async (context) => expectType<boolean>(context.join('r')) });
expectError(procedure({ worker: { group: 'cpu' } }));
expectError(procedure({ worker: { file: '/x.js' }, handler: async () => 1 }));
void new Server({ router, workers: threads });
expectError(new Server({ router, workers: {} }));
expectType<Promise<number>>(threads.pool('cpu').run<number>('math/add', { a: 1 }, { timeout: 100, exclusive: true }));
void threads.pool('cpu').run({ file: '/x.js', name: 'y' });
expectError(threads.pool('cpu').run(7));

// One connection for every tab: what a browser gets of this subpath, in Node too
expectType<WrpcClientProxy>(new WrpcClientProxy({ url: 'wss://api.example.com', callTimeout: 7000 }));
expectAssignable<WrpcClientProxyOptions>({ ws: { maxHighWaterMark: 65536 } });
declare const shared: WrpcClient<{ chat: { say(text: string): void } }>;
expectType<WrpcClientProxy>(new WrpcClientProxy({ client: shared, logger: false }));
expectType<WrpcClientProxy>(new WrpcClientProxy({ client: WrpcClient.start('wss://api.example.com') }));
expectType<WrpcClientProxy>(new WrpcClientProxy({ client: () => connect('wss://api.example.com') }));
expectError(new WrpcClientProxy({ client: 'wss://api.example.com' }));
expectError(new WrpcClientProxy({ client: connect('wss://api.example.com') }));
// The options of a connection are its client's: beside `client` they are refused.
expectError(new WrpcClientProxy({ client: shared, heartbeat: true }));
expectError(new WrpcClientProxy({ client: shared, url: 'wss://api.example.com' }));
expectError(new WrpcClientProxy({ client: shared, authenticate: async () => {} }));
expectAssignable<WrpcClientProxySharedOptions>({ client: shared, logger: false, pages: { maxCalls: 100 } });
// What is the proxy's own goes with either connection.
const limited = new WrpcClientProxy({
  url: 'wss://api.example.com',
  pages: { maxSubscriptions: 32, idleTimeout: 120_000 },
});
expectType<WrpcClientProxy>(new WrpcClientProxy({ client: shared, pages: { maxCalls: 100, maxStreams: 8 } }));
expectError(new WrpcClientProxy({ client: shared, pages: { maxCalls: '100' } }));
expectError(new WrpcClientProxy({ pages: { maxCals: 100 } }));
expectType<number>(limited.pages);
expectType<{ streams: number; bytes: number }>(limited.held);
expectType<'event'>(ClientEventTransport.kind);
declare const tab: SharedWorker;
connect('wss://api.example.com', { transport: ClientEventTransport, worker: tab });
