/**
 * `@alexify/wrpc/worker/router` — procedures that run in the worker a page is
 * connected through, beside the server's: one file for a browser and Node.
 *
 * @experimental
 */

import type { DefinedHooks, Emitter, WrpcLogger, WrpcTelemetry, WrpcTelemetryOptions } from '../client.js';
import type {
  AuthGate,
  Broadcast,
  Client,
  ClientHost,
  InboundEventOrder,
  QueueLevel,
  RoomRegistry,
  Router,
  RouterHooks,
  SettingsLevel,
} from '../rpc.js';

export { defineRouter, procedure, tracked, createEventLog } from '../rpc.js';

export interface RouterHostOptions extends Omit<SettingsLevel, 'codec'>, QueueLevel {
  /**
   * Who a page is to these procedures. `'none'` (default): nobody — there is
   * no session, and only procedures with `access: 'public'` answer.
   * `'port'`: being a page of this worker is enough — each page has a frozen
   * pseudo-session of its own, `{ token, data: { page }, state }`, so
   * procedures with the default `access: 'session'` answer it.
   *
   * What reaches a worker is a page of the same origin, or whoever such a
   * page handed a port to. That says nothing of the **user**: for that there
   * is `auth`.
   */
  trust?: 'none' | 'port';
  /**
   * The per-call auth gate, injected: `createAuthGate(policy, { level: 'host'
   * })` of `@alexify/wrpc/auth/gate`, asked with the credential in a page's
   * packets. A router that declares `auth` needs one.
   */
  auth?: AuthGate | null;
  /** The host's hooks: in front of the router's, the units' and the procedures'. */
  hooks?: RouterHooks | DefinedHooks<RouterHooks>;
  /**
   * What a page's `load()` is told of this router, in one answer with the
   * server's units: true (default), false for nothing — its procedures still
   * answer `client.call()` — or `'session'`, which under `trust: 'none'` is
   * nothing as well.
   */
  introspection?: boolean | 'session' | { access?: boolean | 'session'; schemas?: boolean; snapshots?: boolean };
  /** Binary attachments in packets (default true). */
  attachments?: boolean;
  /**
   * Where the host's lines go — a handler that threw, a peer that broke the
   * protocol. The console unless told otherwise, as a server's; `false` for
   * none.
   */
  logger?: WrpcLogger | boolean;
  telemetry?: WrpcTelemetry | WrpcTelemetryOptions | null;
  /** The ids this host makes: its clients', their contexts' and streams'. uuid v4 by default. */
  generateId?: (() => string) | null;
  maxBatch?: number;
  maxSubscriptions?: number;
  maxCalls?: number;
  maxStreams?: number;
  maxOutboundStreams?: number;
  maxStreamBuffer?: number;
  streamIdleTimeout?: number;
  streamHoldTimeout?: number;
  observerTimeout?: number;
  maxHeldArgs?: number;
  eventOrder?: InboundEventOrder;
  metaMaxBytes?: number;
}

/**
 * What `new WrpcClientProxy({ router })` takes, and the worker's own way to
 * its pages: `host.broadcast('db/changed', data)` reaches every one of them,
 * `host.to(room)` those a procedure put in a room. Events: `'attach'` and
 * `'detach'`, with the {@link Client} of a page.
 */
export interface RouterHost extends Emitter, ClientHost {
  readonly router: Router;
  readonly rooms: RoomRegistry;
  /** One for each page that is connected. */
  readonly clients: Set<Client>;
  readonly trust: 'none' | 'port';
  getClient(id: string): Client | undefined;
  to(...rooms: Array<string>): Broadcast;
  except(...clients: Array<Client>): Broadcast;
  broadcast(name: string, data?: unknown): number;
  /** Lets go of every page: what one has running here is answered `503`. Its next packet attaches it again. */
  close(): void;
}

/**
 * The host of a router beside a worker's proxy, as a value for its `router`
 * option. A page calls these procedures as it calls the server's, with the
 * same client, and they answer whether there is a server or not.
 *
 * ```js
 * // wrpc-worker.js
 * import { WrpcClient } from '@alexify/wrpc';
 * import { WrpcClientProxy } from '@alexify/wrpc/worker';
 * import { createRouterHost, defineRouter, procedure } from '@alexify/wrpc/worker/router';
 *
 * const drafts = {
 *   save: procedure({ handler: async (context, draft) => db.put('drafts', draft) }),
 * };
 * const host = createRouterHost(defineRouter({ drafts }), { trust: 'port' });
 * new WrpcClientProxy({ client: WrpcClient.start(url), router: host });
 * ```
 */
export declare function createRouterHost(router: Router, options?: RouterHostOptions): RouterHost;
