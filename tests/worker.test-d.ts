import { expectAssignable, expectError, expectType } from 'tsd';
import { MessagePort, Worker } from 'node:worker_threads';

import { RpcServer, Server, connect, defineRouter, procedure } from '../index.js';
import { ClientWorkerTransport, createWorkers, isWorkerPool, serveWorker, WorkerError } from '../src/worker/index.js';
import type {
  WorkerEntry,
  WorkerPool,
  WorkerPoolLike,
  RemoteWorkerPool,
  Workers,
  WorkerPoolStats,
  WorkerTicket,
} from '../src/worker/index.js';

const router = defineRouter({ math: { add: procedure({ access: 'public', handler: async () => 1 }) } });

const threads = createWorkers(
  {
    cpu: { file: new URL('file:///cpu.js'), size: 3, concurrency: 8, queue: { size: 10 }, restart: { min: 1 } },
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
expectType<WorkerPool>(threads.pool('cpu'));
expectType<WorkerPoolStats>(threads.pool('cpu').stats);
expectType<Promise<WorkerTicket>>(threads.pool('cpu').claim({ use: 'feed', signal: new AbortController().signal }));
threads.on('spawn', ({ group, slot, worker }) => {
  expectType<string>(group);
  expectType<number>(slot);
  expectType<Worker | MessagePort>(worker);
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

void connect('worker://cpu', { transport: 'worker', workers: threads, mode: 'stateless', requestTimeout: 100 });
serveWorker((host) => {
  void connect('worker://cpu', { transport: 'worker', workers: host.workers, session: { id: 'web' } });
  expectType<RemoteWorkerPool>(host.workers.pool('cpu'));
  return { router };
});
void new ClientWorkerTransport('worker://cpu').open({ workers: threads });
