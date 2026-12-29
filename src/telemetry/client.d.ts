// Types of `@alexify/wrpc/telemetry`: one file for a page and for Node.

import type { WrpcTelemetry, WrpcTelemetryOptions } from '../client.js';

export type { WrpcTelemetry, WrpcTelemetryOptions };

/**
 * @experimental OpenTelemetry for either end of a connection: the value of
 * the `telemetry` option of `connect()`, `Server`, `RpcServer`, `PeerHost`
 * and `createWorkers()`. One may serve all of them. A client takes nothing
 * else; a server takes the bare options too.
 *
 * ```js
 * const api = require('@opentelemetry/api');
 * const { createTelemetry } = require('@alexify/wrpc/telemetry');
 *
 * const telemetry = createTelemetry({ api });
 * const server = new Server({ router, telemetry });
 * const client = await connect(url, { telemetry });
 * ```
 */
export declare function createTelemetry(options: WrpcTelemetryOptions): WrpcTelemetry;
