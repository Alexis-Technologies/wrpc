/**
 * `@alexify/wrpc/scaling` — the rooms backplane.
 *
 * A backplane carries room events between wrpc instances, so
 * `server.to('chat').emit(...)` reaches everyone in the room across every
 * process rather than only the ones this process holds. It is optional:
 * without one, rooms work exactly the same inside a single instance.
 *
 * Delivery is **at-most-once**. A message published while an instance is
 * between subscriptions, or dropped by the broker, is gone — rooms are a
 * fan-out mechanism, not a queue.
 */

import type { WrpcLogger, SessionStore } from '../../index.js';

/** Removes one subscription; safe to call more than once. */
export type Unsubscribe = () => void | Promise<unknown>;

export type BackplaneHandler = (message: string) => void;

/**
 * The structural contract — anything with this shape plugs into
 * `new Server({ backplane })` / `new RpcServer({ backplane })`.
 *
 * `message` is always a string (the rooms layer serializes its own
 * envelope), so an adapter never has to know the payload shape.
 */
export interface Backplane {
  name?: string;
  publish(channel: string, message: string): void | Promise<unknown>;
  subscribe(channel: string, handler: BackplaneHandler): Unsubscribe | Promise<Unsubscribe>;
  close(): void | Promise<unknown>;
}

export interface MemoryBackplaneOptions {
  /** Channel namespace; default 'wrpc'. */
  prefix?: string;
  /** Defaults to the global console; `false` silences the backplane. */
  logger?: WrpcLogger | boolean;
}

/**
 * In-process backplane: the reference implementation, and what makes
 * multi-instance fan-out testable without a broker — two RpcServer
 * instances sharing one MemoryBackplane behave like two processes sharing
 * a Redis. Delivery is deferred to a microtask, like a real broker's.
 */
export declare class MemoryBackplane implements Backplane {
  constructor(options?: MemoryBackplaneOptions);
  readonly name: string;
  /** Number of channels with at least one subscriber. */
  readonly size: number;
  publish(channel: string, message: string): void;
  subscribe(channel: string, handler: BackplaneHandler): Unsubscribe;
  close(): void;
}

export declare function createMemoryBackplane(options?: MemoryBackplaneOptions): MemoryBackplane;

/**
 * The subset of an ioredis client this adapter uses. Injected, never
 * required — any client with this shape works.
 */
export interface RedisPublisher {
  publish(channel: string, message: string): unknown;
  duplicate?(): RedisSubscriber;
}

export interface RedisSubscriber {
  subscribe(channel: string): unknown;
  unsubscribe?(channel: string): unknown;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
  off?(event: 'message', listener: (...args: Array<any>) => void): unknown;
  removeListener?(event: 'message', listener: (...args: Array<any>) => void): unknown;
  /** Used only on a subscriber the adapter duplicated for itself. */
  quit?(): unknown;
  disconnect?(): unknown;
}

export interface RedisAdapterOptions {
  pub: RedisPublisher;
  /** Defaults to `pub.duplicate()`; a subscribed client cannot publish. */
  sub?: RedisSubscriber;
  /** Channel namespace; default 'wrpc'. */
  prefix?: string;
  /** Defaults to the global console; `false` silences the adapter. */
  logger?: WrpcLogger | boolean;
}

/**
 * Redis backplane over injected ioredis-shaped clients.
 *
 * `close()` releases this adapter's subscriptions and its listener. An
 * INJECTED client is never quit — its lifetime belongs to the caller — but a
 * subscriber the adapter created for itself through `pub.duplicate()` is,
 * since no one else holds a reference to close it.
 */
export declare function createRedisAdapter(options: RedisAdapterOptions): Backplane;

/** Structural check used by RpcServer to reject a malformed backplane. */
export declare function isBackplane(value: unknown): value is Backplane;

export declare const DEFAULT_PREFIX: string;

/**
 * A Redis session store for `sessions: { store }`, ioredis-shaped and
 * injected: `get(key)`, `set(key, value, 'PX', ttl)`, `del(key)` and,
 * for sliding expiry, `pexpire(key, ttl)`. node-redis v4 needs a two-line
 * wrapper for its `set(key, value, { PX })` spelling.
 */
export interface RedisSessionClient {
  get(key: string): Promise<string | null>;
  /** `(...args)` on purpose: ioredis declares `set` as a stack of overloads, which no single signature is assignable from. */
  set(...args: Array<any>): Promise<any>;
  del(...args: Array<any>): Promise<any>;
  pexpire?(...args: Array<any>): Promise<any>;
  /** The sorted-set commands `subjects: true` needs, and `pexpire` with them. */
  zadd?(...args: Array<any>): Promise<any>;
  zrange?(...args: Array<any>): Promise<any>;
  zrem?(...args: Array<any>): Promise<any>;
  zremrangebyscore?(...args: Array<any>): Promise<any>;
}

export interface RedisSessionStoreOptions {
  /**
   * Where a corrupt stored row reports. This store sits below
   * `SessionManager`, which never sees an entry it rejected, so a row that
   * fails to parse — a user silently signed out — would otherwise be
   * invisible from above. The session token is never logged.
   */
  logger?: WrpcLogger | boolean;
  client: RedisSessionClient;
  /** Key prefix; default 'wrpc:session:'. */
  prefix?: string;
  /** Milliseconds; default 24h; 0 = no expiry. */
  ttl?: number;
  /**
   * Keeps which tokens a subject holds (a sorted set per `state.id`), so
   * `RpcServer#revoke({ subject })` deletes their rows: two more commands a
   * write. Default false: the rows of a revoked subject stay, with a warning.
   */
  subjects?: boolean;
}

/** The store `createRedisSessionStore` returns: the core's SessionStore contract, `touch` present when the client has pexpire and ttl > 0. */
export interface RedisSessionStore extends SessionStore {
  readonly name: string;
}

/** A session store over an injected Redis client: what lets ws/wt run without sticky routing. */
export declare function createRedisSessionStore(options: RedisSessionStoreOptions): RedisSessionStore;
export declare const DEFAULT_SESSION_PREFIX: string;
