// Types of `@alexify/wrpc/wt` as a browser gets it (the `browser` condition):
// the client transport alone. The server half, which Node gets beside it, is
// src/webtransport/index.d.ts, which re-exports this file.

import { ClientTransport } from '../client.js';
import type { NegotiatedCompression, WtTransportOptions } from '../client.js';
import type { EncryptionInfo } from '../encryption/browser.js';

/**
 * @experimental The WebTransport (HTTP/3) client transport. One client-opened
 * bidirectional stream (the control stream) carries every packet and stream
 * chunk under a length-prefixed framing; the session comes from
 * `globalThis.WebTransport` or `options.wt.WebTransport`. Declared headers
 * and meta ride the connect URL (the CONNECT request cannot carry them), and
 * cookies do not travel at all — a WebTransport CONNECT sends no
 * credentials, so sessions need a bearer or payload token transport.
 *
 * ```js
 * import { connect, ClientWsTransport } from '@alexify/wrpc';
 * import { ClientWtTransport } from '@alexify/wrpc/wt';
 *
 * const client = await connect('https://host/api', {
 *   transport: [ClientWtTransport, ClientWsTransport],
 *   wt: { serverCertificateHashes },
 * });
 * ```
 */
export declare class ClientWtTransport extends ClientTransport {
  static readonly kind: 'wt';
  constructor(url: string, options?: WtTransportOptions);
  /** The WebTransport session spoken on; null before open() and after close. */
  readonly session: unknown;
  /** The codecs in effect — null until the two lists share one. */
  readonly compression: NegotiatedCompression | null;
  /** The facts of this session's encryption once established, or null. */
  encryption: EncryptionInfo | null;
  /** The largest datagram the session carries; 0 when it carries none. */
  readonly maxDatagramSize: number;
  /** Bytes handed to the session and not yet taken by it; 0 between sessions. */
  readonly bufferedAmount: number;
  writeUnreliable(data: string): boolean;
}
