/**
 * @alexify/wrpc/protoarray — the official protoarray packet codec, which
 * the two ends of a connection negotiate (protocol.md#packet-codecs).
 */

import type { WrpcNegotiatedCodec } from '../client.js';

/** A form of the codec: the envelope's positional JSON, or its binary wire (frame kind 7). */
export type ProtoarrayForm = 'text' | 'binary';

/** `require('@alexify/protoarray')`, by what the codec reads of it. */
export interface ProtoarrayModule {
  readonly Schema: { from(source: object, options?: object): { readonly id: string } };
}

/** `require('@alexify/protoarray/binary')`, by what the codec reads of it. */
export interface ProtoarrayBinaryModule {
  toBinary(schema: any, value: unknown): Uint8Array;
  fromBinary(schema: any, bytes: Uint8Array): unknown;
}

export interface ProtoarrayCodecOptions {
  /**
   * The forms this end speaks, preferred first; `['text', 'binary']` by
   * default. A server selects by its own order; SSE carries the text form
   * only.
   */
  readonly forms?: ReadonlyArray<ProtoarrayForm>;
  /**
   * protoarray itself, injected: the envelope is read from its snapshots by
   * it instead of the built-in standalone module (the same wire), and it is
   * what compiles the schemas of typed payloads.
   */
  readonly protoarray?: ProtoarrayModule;
  /** Its `./binary` subpath, for the binary form of an injected protoarray. */
  readonly binary?: ProtoarrayBinaryModule;
}

export interface ProtoarrayCodec extends WrpcNegotiatedCodec {
  readonly name: 'protoarray';
  readonly forms: ReadonlyArray<ProtoarrayForm>;
}

/** The protoarray packet codec, for the `codec` option of a server, a client or a peer. */
export declare function protoarrayCodec(options?: ProtoarrayCodecOptions): ProtoarrayCodec;
