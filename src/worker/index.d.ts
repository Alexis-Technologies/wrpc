// One connection for every tab: all of this subpath that a browser gets.
export * from './browser.js';

/**
 * `@alexify/wrpc/worker` in Node — the threads of a server process, described
 * in one place and by name, over `node:worker_threads`, beside the two classes
 * a browser gets of this subpath.
 *
 * @experimental The API may change in a minor release.
 */

import type { EventLoopUtilization } from 'node:perf_hooks';
import type { ResourceLimits, Worker, MessagePort } from 'node:worker_threads';
import type { ProcedureWorkers, SessionStore } from '../rpc.js';
import type { Backplane } from '../scaling/index.js';

export type {
  ProcedureWorker,
  ProcedureWorkers,
  WorkerBroadcast,
  WorkerContext,
  WorkerContextClient,
  WorkerContextServer,
} from '../rpc.js';
import type {
  ClientTransport,
  Emitter,
  RpcServer,
  RpcServerOptions,
  WrpcLogger,
  WrpcTelemetry,
  WrpcTelemetryOptions,
} from '../../index.js';

/** A group of threads wRPC runs itself. Give it a `file` or a `spawn`. */
export interface WorkerGroupOptions {
  /** An absolute path or a `file:` URL of what exports `serveWorker(...)`, CommonJS or an ES module. */
  file?: string | URL;
  /**
   * Starts the thread of one place itself, and again for every replacement:
   * a `Worker` whose file calls `serveWorker()`, or the port of one served
   * by `serveWorker(...).attach(port)`.
   */
  spawn?: (slot: number) => Worker | MessagePort;
  /** How many threads; default one less than the machine runs in parallel, one at least. */
  size?: number;
  /**
   * Its threads listen for connections: the function given to
   * `serveWorker()` answers a server built with `...host.listen`. One `port`
   * for all of them where the kernel shares it out (Linux, Node.js 22.12 or
   * later) or the group has `size: 1`; else `ports`, one for each thread.
   * They listen once every group can work, and stop first.
   */
  listen?:
    | { port: number; ports?: undefined; host?: string }
    | { ports: Array<number>; port?: undefined; host?: string };
  /** How many calls share a thread; default 64. An `exclusive` call shares it with none. */
  concurrency?: number;
  /**
   * How many may wait for a thread before the next is refused with a 503,
   * default 1024, and for how long each does before it is, in ms: default
   * 30 000, 0 for as long as it takes. Not the time the work itself takes.
   */
  queue?: { size?: number; timeout?: number };
  /** How many subscriptions a thread runs at once, counted apart from its calls; default 256. */
  maxFeeds?: number;
  /** How long a thread may take to load and, once more, to be ready, in ms; default 10 000. */
  readyTimeout?: number;
  /**
   * How long a thread whose work is overdue may stay silent before it is
   * replaced, in ms; default 10 000. One that listens is asked all the time,
   * overdue or not; default 30 000.
   */
  stallTimeout?: number;
  /**
   * The pause before a dead thread is replaced, in ms: none after its first
   * death, `min` (100) after the second in a row, twice the last after each
   * next up to `max` (30 000). A thread that worked for `max` starts over.
   */
  restart?: { min?: number; max?: number };
  /** The rest go to the `Worker` as they are. */
  workerData?: unknown;
  env?: NodeJS.ProcessEnv;
  execArgv?: Array<string>;
  resourceLimits?: ResourceLimits;
}

/** What a group is doing now. */
export interface WorkerPoolStats {
  size: number;
  ready: number;
  calls: number;
  feeds: number;
  sessions: number;
  queued: number;
  /** How many threads died and were replaced, since the start. */
  restarts: number;
}

export interface WorkerThreadInfo {
  slot: number;
  threadId: number;
  state: 'loaded' | 'ready' | 'draining' | 'gone';
  calls: number;
  feeds: number;
  sessions: number;
  /** Where the thread's server listens, when it has an `address()` that says. */
  address: { address: string; family: string; port: number } | null;
  /**
   * How busy the thread's loop has been since it started: what
   * `performance.eventLoopUtilization(now, before)` makes the share of an
   * interval of. `null` for a thread that is no `Worker` of the group's.
   */
  eventLoop: EventLoopUtilization | null;
}

export interface WorkerClaim {
  /** What the thread is wanted for; default `'call'`. */
  use?: 'call' | 'feed' | 'session';
  /** A call that has its thread to itself. */
  exclusive?: boolean;
  signal?: AbortSignal | null;
}

/** The right to one thread for one piece of work. */
export interface WorkerTicket {
  /** wRPC's own link to the thread; opaque. */
  readonly link: unknown;
  /**
   * Optional: what lets a thread of another group use this one — the way to
   * the ticket's thread for `asker`, under a key it keeps the link by.
   */
  share?(asker: string): { key: string; port: MessagePort | null };
  /** The work is over; more than once is once. */
  release(): void;
  /** The work is past its deadline and goes on: a thread that does not even answer is replaced. */
  overdue(): void;
}

/** What `run()` runs: a procedure of the group's router, or the export of a file, by its absolute path or `file:` URL. */
export type WorkerTarget = string | { file: string; name?: string };

export interface WorkerRunOptions {
  /** Taken back: rejects at once with the signal's reason; the handler hears it. */
  signal?: AbortSignal | null;
  /** Milliseconds, rejected with a 408 past them; none by default. */
  timeout?: number;
  /** Whether it has its thread to itself; the procedure's own `worker` is not asked. Default false. */
  exclusive?: boolean;
}

/**
 * Runs `target` in the group for this code and not for a client: its
 * arguments are checked by its input, and no hook, right or queue stands in
 * front of it. Values keep their types, as structured clone does.
 */
export interface WorkerRun {
  run<T = any>(target: WorkerTarget, args?: unknown, options?: WorkerRunOptions): Promise<T>;
}

/** What a group of threads is to whoever gives it work: structural, so an application may bring its own. */
export interface WorkerPoolLike {
  claim(options?: WorkerClaim): Promise<WorkerTicket>;
  start(): Promise<unknown>;
  close(options?: { drain?: number }): Promise<unknown>;
  readonly healthy?: boolean;
}

/** One group of `createWorkers()`. */
export interface WorkerPool extends WorkerPoolLike, WorkerRun {
  readonly name: string;
  readonly size: number;
  /** Whether its threads listen for connections. */
  readonly listens: boolean;
  readonly stats: WorkerPoolStats;
  readonly threads: Array<WorkerThreadInfo>;
  readonly healthy: boolean;
}

/** A thread that started. `worker` is what the group runs it by, its messages the application's; null for one of Piscina's. */
export interface WorkerSpawnEvent {
  group: string;
  slot: number;
  worker: Worker | MessagePort | null;
}

/** A thread that died and is being replaced; `failures` in a row. */
export interface WorkerLostEvent {
  group: string;
  slot: number;
  failures: number;
  error: Error | null;
}

/** The threads of a process, a group by its name. */
export interface Workers extends Emitter, ProcedureWorkers {
  readonly groups: Array<string>;
  /** False before `start()`, after `close()`, and while a group has no thread that stays up. */
  readonly healthy: boolean;
  /**
   * The sessions and the backplane of the threads, as options of a server of
   * this one: `new Server({ router, ...threads.shared })` is one more
   * instance of the application they are.
   */
  readonly shared: { sessions: { store: SessionStore }; backplane: Backplane };
  pool(name: string): WorkerPool;
  /** Starts every group: all are up when it answers, or none is — with a `WorkerError` that says why. */
  start(): Promise<this>;
  /** Replaces the threads of one group, or of each, one at a time; `drain` ms for the calls of each. */
  restart(name?: string, options?: { drain?: number }): Promise<void>;
  close(options?: { drain?: number }): Promise<void>;
  on(event: 'spawn', listener: (event: WorkerSpawnEvent) => void): void;
  on(event: 'lost', listener: (event: WorkerLostEvent) => void): void;
  on(event: string, listener: (value: any) => unknown): void;
}

export interface WorkersOptions {
  logger?: WrpcLogger | boolean;
  /** Counts what the groups do (`wrpc.worker.*`); the servers of the threads have options of their own. */
  telemetry?: WrpcTelemetry | WrpcTelemetryOptions | null;
  /** Where the sessions of the threads' servers are kept; default the memory of the thread that creates the groups. */
  sessions?: SessionStore;
  /**
   * What the rooms of the threads' servers span; default these threads and no
   * further. One for the process, whatever the number of its threads. Yours
   * to close.
   */
  backplane?: Backplane;
  /** What the `instanceId` of each thread's server begins with; default one of `generateId`'s. No `.` in it. */
  instanceId?: string;
  /**
   * What makes that id: uuid v4 unless the app brings its own (cuid, ulid).
   * A function stays in its thread, so the server of each thread is given
   * its own: `new Server({ router, generateId, ...host.shared })`.
   */
  generateId?: () => string;
}

/** What the servers in the threads have in common: options for each (`new Server({ router, ...host.shared })`). */
export interface WorkerShared {
  /** One for every thread that ever starts: it names an instance of the cluster. */
  instanceId: string;
  sessions: { store: SessionStore };
  backplane: Backplane;
}

/**
 * Describes the threads of this process. A group is its options, a pool of
 * the application's own, or — `serveWorker(...)` itself — this very thread:
 * a group of one that others can call, and a test runs without threads.
 */
export declare function createWorkers(
  groups: Record<string, WorkerGroupOptions | WorkerPoolLike | WorkerEntry>,
  options?: WorkersOptions,
): Workers;

/** Where the server of a thread is to listen: options of a `Server`, or of `listen()` of a `node:http` one or fastify. */
export interface WorkerListen {
  port: number;
  /** True where the threads of the group share the port. */
  reusePort: boolean;
  host?: string;
}

/** Where a thread is, for the function given to `serveWorker()`. */
export interface WorkerHost {
  readonly group: string;
  readonly slot: number;
  /** The groups of the process, for this thread to give work to. */
  readonly workers: RemoteWorkers;
  /** `null` in a group without `listen`. */
  readonly listen: WorkerListen | null;
  /** What makes the servers of the threads one application; `null` in a task of Piscina, no place for a server. */
  readonly shared: WorkerShared | null;
}

/** The groups as a thread sees them: it uses them, and neither starts nor ends any. */
export interface RemoteWorkers extends ProcedureWorkers {
  readonly groups: Array<string>;
  pool(name: string): RemoteWorkerPool;
}

export interface RemoteWorkerPool extends WorkerPoolLike, WorkerRun {
  readonly name: string;
}

/** Anything a thread runs instead of a bare router: a `Server`, a framework's instance behind two functions. */
export interface WorkerServer {
  /**
   * The core behind it, for a server that has one under another name
   * (fastify's `app.wrpc`): what other threads reach this one by.
   */
  rpc?: RpcServer;
  /** Asked once it listens: whether that is where the group meant. */
  address?(): unknown;
  /** Called once every group of the process has loaded. */
  listen(): unknown;
  close(options?: { drain?: number }): unknown;
}

export interface ServeWorkerOptions extends RpcServerOptions {
  /** Awaited before the thread ends: what the application opened in it. */
  onStop?: () => unknown;
}

/** A thread that answers with a core it has already, whose options are its own. */
export interface ServeWorkerCore {
  rpc: RpcServer;
  onStop?: () => unknown;
}

export type WorkerServes = ServeWorkerOptions | ServeWorkerCore | WorkerServer;

/** What the file of a group exports. */
export interface WorkerEntry {
  /** Answers a group over `port` from this very thread. */
  attach(port: MessagePort): unknown;
}

/** Describes what a thread serves: `module.exports = serveWorker({ router })`. */
export declare function serveWorker(
  serve: ServeWorkerOptions | ServeWorkerCore | ((host: WorkerHost) => WorkerServes | Promise<WorkerServes>),
): WorkerEntry;

/**
 * Marks `value` — a result, a feed's value, the arguments of `run()` — to
 * hand over the buffers and ports of `list` instead of copying them. They
 * are gone where it is called once it is sent.
 */
export declare function transfer<T>(value: T, list: Array<ArrayBuffer | MessagePort>): T;

/** Structural check of a group of threads. */
export declare function isWorkerPool(value: unknown): value is WorkerPoolLike;

/** A group whose threads did not start; `cause` is what the first of them said. */
export declare class WorkerError extends Error {
  readonly name: 'WorkerError';
  readonly code: 'ALX_ERR_WORKER_START';
  constructor(message: string, options?: ErrorOptions);
}

/**
 * A
 * client of a server in another **thread** — `connect('worker://cpu', {
 * transport: ClientWorkerTransport, workers })`. The transport of a page to
 * the worker that holds its connection is {@link ClientEventTransport}.
 */
export declare class ClientWorkerTransport extends ClientTransport {
  static readonly kind: 'worker';
  readonly mode: 'session' | 'stateless';
  open(options?: {
    workers: Workers | RemoteWorkers | WorkerPoolLike;
    mode?: 'session' | 'stateless';
    headers?: Record<string, string>;
    meta?: Record<string, unknown>;
    session?: Record<string, unknown>;
    requestTimeout?: number;
  }): Promise<void>;
  write(data: string | Uint8Array): boolean;
  close(): void;
}
