// Types of `@alexify/wrpc/worker` as a browser gets it (the `browser`
// condition): one connection for every tab. The threads of a server process,
// which Node gets beside it, are src/worker/index.d.ts, which re-exports this
// file.

import { ClientTransport, Emitter } from '../client.js';
import type { WrpcClientOptions } from '../client.js';

export interface WrpcClientProxyOptions extends WrpcClientOptions {
  /**
   * The server the worker connects to. Defaults to `self.location`'s origin
   * with the matching `ws:`/`wss:` scheme — right for a Service Worker on
   * the site it serves; a SharedWorker proxying to another origin names it.
   */
  url?: string;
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
  constructor(options?: WrpcClientProxyOptions);
  open(): Promise<void>;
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
