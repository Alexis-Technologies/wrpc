// Types of `@alexify/wrpc/worker` as a browser gets it (the `browser`
// condition): one connection for every tab. The threads of a server process,
// which Node gets beside it, are src/worker/index.d.ts, which re-exports this
// file.

import { ClientTransport, Emitter } from '../client.js';
import type { WrpcClient, WrpcClientOptions } from '../client.js';
import type { RouterHost } from './router.js';

/** What a proxy takes for itself, whoever its connection is. */
export interface WrpcClientProxyOwnOptions {
  /**
   * @experimental Procedures that run in this worker: `createRouterHost(router)`
   * of `@alexify/wrpc/worker/router`. A page calls them with the same client,
   * and `load()` tells it of both. A procedure the router has is never the
   * server's; every other goes on to the server. They answer without one.
   */
  router?: RouterHost;
  /**
   * What ONE page may have on the connection, which the server counts as one
   * for the worker and all of them, and how long a page may say nothing.
   * Nothing of it applies unless it is said.
   */
  pages?: {
    /** Calls in flight; one more is a `429`, answered in the worker. */
    maxCalls?: number;
    /** Open subscriptions; one more ends with a `429`. */
    maxSubscriptions?: number;
    /** Uploads at once; the writer of one more is told a `429`. */
    maxStreams?: number;
    /**
     * Milliseconds a page may say nothing — no packet, no ping of its
     * heartbeat — before it is let go of: what it had is stopped at the server
     * and answered `503`, and its next packet brings it back. `0` (default):
     * never.
     */
    idleTimeout?: number;
  };
}

/** A proxy that dials a connection of its own: the options of that connection are its options. */
export interface WrpcClientProxyOptions extends WrpcClientOptions, WrpcClientProxyOwnOptions {
  /**
   * The server the worker connects to. Defaults to `self.location`'s origin
   * with the matching `ws:`/`wss:` scheme — right for a Service Worker on
   * the site it serves; a SharedWorker proxying to another origin names it.
   */
  url?: string;
}

/**
 * A proxy on a client it is handed: beside `client` it takes what is its own
 * (`router`, `pages`, `logger`), and every option of a connection is the
 * client's — here it is refused, by the types and with a `ConfigError`.
 */
export interface WrpcClientProxySharedOptions extends WrpcClientProxyOwnOptions {
  /**
   * The connection the pages share, instead of one of the proxy's own: a
   * client the worker's code goes on using itself. One socket then carries
   * the calls, feeds and streams of the worker and of every page, each its
   * own, and an event of the server's reaches them all.
   *
   * A stream of the server's is handed to whoever is first sent a packet that
   * contains its id, and held until then within this client's
   * `maxStreamBuffer`, `maxStreams` and `streamIdleTimeout`. The id is looked
   * for as text: the server's `generateId` must not be a counter.
   *
   * The connection stays the client's: `close()` of the proxy leaves it
   * open, and every option of a connection — `url`, `reconnect`,
   * `heartbeat`, `encryption`, `authenticate`, … — is given to the client. Beside
   * `client` only the proxy's own `router` and `logger` are taken; anything
   * else is a `ConfigError`.
   *
   * Make the proxy in the first turn of the worker, before any `await`: the
   * `connect` event of the first page finds nobody otherwise. A client of
   * `WrpcClient.start()` is there at once; a function is asked for one when a
   * page first needs the server — and again after it failed, or after its
   * client was closed. It has thirty seconds to answer.
   */
  client: WrpcClient<any> | (() => WrpcClient<any> | Promise<WrpcClient<any>>);
  /** Where the proxy's own lines go: what happens between the pages and the socket. */
  logger?: WrpcClientOptions['logger'];
}

/**
 * The worker's half: holds one connection to the server and carries the
 * calls, events, subscriptions and streams of every page that dials it
 * through {@link ClientEventTransport}. For a SharedWorker and a
 * ServiceWorker alike.
 *
 * ```js
 * // wrpc-worker.js
 * import { WrpcClientProxy } from '@alexify/wrpc/worker';
 *
 * await new WrpcClientProxy({ url: 'wss://api.example.com/api' }).open();
 * ```
 */
export declare class WrpcClientProxy extends Emitter {
  /**
   * A worker has one proxy at a time: beside one that is open this throws a
   * `ConfigError`.
   */
  constructor(options: WrpcClientProxySharedOptions);
  constructor(options?: WrpcClientProxyOptions);
  /** How many pages are connected. */
  readonly pages: number;
  /**
   * What waits in the worker until a packet says whose it is: the streams of
   * the server's on a connection that is shared (`client`), the uploads of the
   * pages beside a `router` — how many, and the bytes they hold.
   */
  readonly held: { streams: number; bytes: number };
  /**
   * Connects, where the connection is the proxy's own — a page's first packet
   * does the same. Also brings back a proxy that was closed.
   */
  open(): Promise<void>;
  /**
   * The end of the proxy, until an `open()`: every page is told `503` for
   * what it was waiting for and its port is closed — the page dials again, and
   * finds whoever listens then — and the worker is free for another proxy. A
   * connection the proxy dialled is closed; a `client` it was handed stays open.
   */
  close(): void;
}

/**
 * The page's half: a client's transport to the worker that holds the
 * connection, over a `MessagePort`. Always with the `worker` option, and
 * never in a fallback list. (The transport to a server in another **thread**
 * is `ClientWorkerTransport`, in Node.)
 *
 * ```js
 * import { connect } from '@alexify/wrpc';
 * import { ClientEventTransport } from '@alexify/wrpc/worker';
 *
 * const worker = new SharedWorker('/wrpc-worker.js', { name: 'wrpc' });
 * const client = await connect(url, { transport: ClientEventTransport, worker });
 * ```
 */
export declare class ClientEventTransport extends ClientTransport {
  static readonly kind: 'event';
}
