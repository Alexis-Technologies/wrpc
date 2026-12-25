/**
 * `@alexify/wrpc/worker` — the threads of a server process, described in one
 * place and by name, over `node:worker_threads`. Node-only.
 *
 * @experimental The API may change in a minor release.
 */

import type { ResourceLimits, Worker, MessagePort } from 'node:worker_threads';
import type { Emitter, RpcServerOptions, WrpcLogger } from '../../index.js';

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
  /** How many calls share a thread; default 64. An `exclusive` call shares it with none. */
  concurrency?: number;
  /** How many may wait for a thread before the next is refused with a 503; default 1024. */
  queue?: { size?: number };
  /** How many subscriptions a thread runs at once, counted apart from its calls; default 256. */
  maxFeeds?: number;
  /** How long a thread may take to load and, once more, to be ready, in ms; default 10 000. */
  readyTimeout?: number;
  /** How long a thread whose work is overdue may stay silent before it is replaced, in ms; default 10 000. */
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
  /** The work is over; more than once is once. */
  release(): void;
  /** The work is past its deadline and goes on: a thread that does not even answer is replaced. */
  overdue(): void;
}

/** What a group of threads is to whoever gives it work: structural, so an application may bring its own. */
export interface WorkerPoolLike {
  claim(options?: WorkerClaim): Promise<WorkerTicket>;
  start(): Promise<unknown>;
  close(options?: { drain?: number }): Promise<unknown>;
  readonly healthy?: boolean;
}

/** One group of `createWorkers()`. */
export interface WorkerPool extends WorkerPoolLike {
  readonly name: string;
  readonly size: number;
  readonly stats: WorkerPoolStats;
  readonly threads: Array<WorkerThreadInfo>;
  readonly healthy: boolean;
}

/** A thread that started. `worker` is what the group runs it by: its messages are the application's. */
export interface WorkerSpawnEvent {
  group: string;
  slot: number;
  worker: Worker | MessagePort;
}

/** A thread that died and is being replaced; `failures` in a row. */
export interface WorkerLostEvent {
  group: string;
  slot: number;
  failures: number;
  error: Error | null;
}

/** The threads of a process, a group by its name. */
export interface Workers extends Emitter {
  readonly groups: Array<string>;
  /** False before `start()`, after `close()`, and while a group has no thread that stays up. */
  readonly healthy: boolean;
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

export declare function createWorkers(
  groups: Record<string, WorkerGroupOptions | WorkerPoolLike>,
  options?: { logger?: WrpcLogger | boolean },
): Workers;

/** Where a thread is, for the function given to `serveWorker()`. */
export interface WorkerHost {
  readonly group: string;
  readonly slot: number;
}

/** Anything a thread runs instead of a bare router: a `Server`, a framework's instance behind two functions. */
export interface WorkerServer {
  /** Called once every group of the process has loaded. */
  listen(): unknown;
  close(options?: { drain?: number }): unknown;
}

export interface ServeWorkerOptions extends RpcServerOptions {
  /** Awaited before the thread ends: what the application opened in it. */
  onStop?: () => unknown;
}

/** What the file of a group exports. */
export interface WorkerEntry {
  /** Answers a group over `port` from this very thread. */
  attach(port: MessagePort): unknown;
}

/** Describes what a thread serves: `module.exports = serveWorker({ router })`. */
export declare function serveWorker(
  serve:
    | ServeWorkerOptions
    | ((host: WorkerHost) => ServeWorkerOptions | WorkerServer | Promise<ServeWorkerOptions | WorkerServer>),
): WorkerEntry;

/** Structural check of a group of threads. */
export declare function isWorkerPool(value: unknown): value is WorkerPoolLike;

/** A group whose threads did not start; `cause` is what the first of them said. */
export declare class WorkerError extends Error {
  readonly name: 'WorkerError';
  readonly code: 'ALX_ERR_WORKER_START';
  constructor(message: string, options?: ErrorOptions);
}
