/**
 * `@alexify/wrpc/worker/piscina` — a group of threads that a Piscina of
 * yours runs, over an INJECTED instance: wRPC neither depends on `piscina`
 * nor closes what it was handed.
 *
 * @experimental Part of `@alexify/wrpc/worker`.
 */

import type { WrpcLogger } from '../../../index.js';
import type { WorkerPool } from '../index.js';

/** What the adapter uses of a Piscina instance. */
export interface PiscinaLike {
  run(task: any, options?: any): Promise<any>;
  readonly maxThreads: number;
  readonly queueSize: number;
  readonly threads: ReadonlyArray<{ readonly threadId: number; terminate(): unknown }>;
}

export interface PiscinaPoolOptions {
  /**
   * The instance. Its size, queue and limits are its own options, and its
   * threads go on running your tasks beside wRPC's. Yours to close, after
   * the group.
   */
  piscina: PiscinaLike;
  /** An absolute path or a `file:` URL of what exports `serveWorker(...)`. Without it only the exports of files run. */
  file?: string | URL;
  /**
   * How many threads are held for what has no end of its own: subscriptions
   * whose handlers run in the group, and the `'session'` clients of the
   * `worker` transport. Default 0.
   */
  links?: number;
  /** How many subscriptions one link runs at once; default 256. */
  maxFeeds?: number;
  /** How long a link may take to load, in ms; default 10 000. */
  readyTimeout?: number;
  /** How long a thread whose call is overdue may stay silent before it is ended, in ms; default 10 000. */
  stallTimeout?: number;
  /** Defaults to that of `createWorkers()`. */
  logger?: WrpcLogger | boolean;
}

/** A group for `createWorkers()`: `{ reports: createPiscinaPool({ piscina, file, links: 1 }) }`. */
export declare function createPiscinaPool(options: PiscinaPoolOptions): WorkerPool;
