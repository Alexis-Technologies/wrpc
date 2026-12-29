// The browser-safe half of the hand-maintained type surface: everything a
// client bundle can reach, and NOTHING that needs node types — a browser TS
// project without @types/node compiles against this file. The root index.d.ts
// re-exports all of it and adds the server surface on top; index.browser.d.ts
// (the `browser` types condition) re-exports ONLY this.

import type { Encryption, EncryptionInfo } from './encryption/browser.js';
import type { WrpcError } from './errors.js';
import type { EventOrderLimits, EventOrderMode, HookExtra, Principal, RequestHead } from './rpc.js';

/**
 * Structural view of a node Writable — what finalize()/pipe() need. Typed
 * structurally so this file stays free of node imports: a browser TS
 * project without @types/node must compile against it.
 */
export interface WritableLike {
  write(chunk: unknown, callback?: (error?: Error | null) => void): boolean;
  end(): void;
  on(event: string, listener: (...args: Array<any>) => void): unknown;
  once(event: string, listener: (...args: Array<any>) => void): unknown;
}

export declare class Emitter {
  /**
   * `warn` takes the warning printed past `maxListeners`: the console when it
   * is not given, nowhere for `null`. A class that takes a `logger` routes it
   * there, and `logger: false` silences it.
   */
  constructor(options?: { maxListeners?: number; warn?: ((message: string) => void) | null });
  emit(eventName: PropertyKey, value?: unknown): Promise<void>;
  on(eventName: PropertyKey, listener: (value: any) => void): void;
  once(eventName: PropertyKey, listener: (value: any) => void): void;
  off(eventName: PropertyKey, listener?: (value: any) => void): void;
  clear(eventName?: PropertyKey): void;
  listeners(eventName: PropertyKey): Array<(value: any) => void>;
  listenerCount(eventName: PropertyKey): number;
  eventNames(): Array<PropertyKey>;
}

/**
 * The REST-mode body codec (`codec.rest`): encodes VALUES — the plain
 * result, the wire error object, the request body — never packet
 * envelopes. Binary is allowed here (whole HTTP bodies, no framing to
 * collide with), unlike the text-only packet half.
 */
export interface WrpcRestCodec {
  encode(value: unknown): string | Uint8Array;
  decode(body: Uint8Array | string): unknown;
  /** Overrides `application/json` on REST bodies, both directions. */
  contentType?: string;
}

export interface WrpcPacketCodec {
  encode(packet: unknown): string;
  decode(text: string): unknown;
  /** Overrides `application/json` on packet-mode HTTP/SSE requests. */
  contentType?: string;
  /** REST bodies stay JSON unless this section re-frames them. */
  rest?: WrpcRestCodec;
}

/** A codec carries the packet half, the rest section, or both. */
export type WrpcCodec = WrpcPacketCodec | { rest: WrpcRestCodec };

/**
 * Structural check for an injected wire codec (shared with the server) —
 * a narrowing predicate, like every isX guard in the package.
 */
export declare function isCodec(value: unknown): value is WrpcCodec;

/** The carriers a negotiated codec is offered on (protocol.md#packet-codecs). */
export type WrpcCodecCarrier = 'ws' | 'http' | 'sse' | 'port' | 'wt' | 'webrtc' | 'broker';

/**
 * The codec of one connection that agreed on a token: what its transport
 * writes and reads every packet with.
 */
export interface WrpcConnectionCodec {
  readonly negotiated: true;
  /** The token the two ends agreed on, as `pa.t.<id>`. */
  readonly token: string;
  readonly form: 'text' | 'binary';
  /** The Content-Type of a packet-mode HTTP body in this form. */
  readonly contentType: string;
  /**
   * A packet or a batch as this connection writes it: `serialized` is what
   * the Serialization stage made of the payload, `frames` whether a packet
   * holding bytes leaves as an attachments frame.
   */
  encode(value: unknown, serialized?: unknown, frames?: boolean): string | Uint8Array;
  /** The packet or batch of a message; throws for one this codec did not write. */
  decode(data: string | Uint8Array): unknown;
  /**
   * The typed payloads this connection reads and writes
   * (protocol.md#typed-payloads). A host puts the table of an agreement
   * here — one it shares with the connections that made the same offer.
   */
  payloads?: WrpcPayloadTable | null;
}

/** A payload's schema as a negotiated codec compiled it. */
export interface WrpcCompiledPayload {
  readonly id: string;
  readonly keys: ReadonlyArray<string>;
  encode(value: unknown): unknown;
  decode(wire: unknown): unknown;
  toBinary: ((value: unknown) => Uint8Array) | null;
  fromBinary: ((bytes: Uint8Array) => unknown) | null;
}

/** The typed payloads of one connection: offered keys read, agreed ones written. */
export interface WrpcPayloadTable {
  readonly form: 'text' | 'binary';
  readonly size: number;
  offer(key: string, compiled: WrpcCompiledPayload): void;
  agree(key: string): void;
  has(key: string): boolean;
  write(key: string, value: unknown): unknown;
  read(key: string, raw: unknown): unknown;
  /**
   * Whether this table is shared and takes no further key: a host hands the
   * connections that make one offer one table. A table without `seal` and
   * `fork` is simply never shared.
   */
  readonly sealed?: boolean;
  /** The table of a request/response carrier: it agrees on nothing. */
  readonly stateless?: boolean;
  /** This table, shared from here on. */
  seal?(): WrpcPayloadTable;
  /** A table of its own with the same keys, for a connection that offers more. */
  fork?(): WrpcPayloadTable;
}

/**
 * A packet codec the two ends negotiate per connection — `protoarrayCodec()`
 * of `@alexify/wrpc/protoarray`, or anything shaped like it: each end
 * offers its tokens, the server selects one, and a connection with nothing
 * in common speaks JSON.
 */
export interface WrpcNegotiatedCodec {
  /** The tokens this end offers on `carrier`, preferred first. */
  offers(carrier?: WrpcCodecCarrier): string[];
  /** The token a server answers an offer with, or null for JSON. */
  select(offered: ReadonlyArray<string>, carrier?: WrpcCodecCarrier): string | null;
  /** Whether this end speaks `token`. */
  speaks(token: string): boolean;
  /**
   * The codec of one connection that agreed on `token`. `payloads: null` is
   * a request/response carrier's: it agrees on no payload, so a codec may
   * hand every such request the same one.
   */
  open(token: string, payloads?: WrpcPayloadTable | null): WrpcConnectionCodec;
  /** REST bodies, as a static codec's `rest` section. */
  readonly rest?: WrpcRestCodec;
  /** A payload's schema, compiled, or null (protocol.md#typed-payloads). */
  compile?(source: object): WrpcCompiledPayload | null;
  /** Why `compile` answered null for a source — an error, or words — or null. */
  why?(source: object): unknown;
  /** A client's schemas of the payloads it may type, by key. */
  contract?(): Map<string, WrpcCompiledPayload | null>;
  /** The host's level of the `codec` setting. */
  readonly settings?: object;
}

/** Whether `value` is a negotiated codec: `offers`, `select` and `open`. */
export declare function isNegotiatedCodec(value: unknown): value is WrpcNegotiatedCodec;

/**
 * A per-message compression codec for the transports that have nothing
 * under them (WebRTC data channels, WebTransport streams): `id` is what
 * the two ends compare — a peer compresses only for a peer that named the
 * same codec — and either method may answer a promise (a browser's
 * CompressionStream can only). `decode` MUST stop at `maxOutput` bytes.
 * The platform default is raw deflate (`'deflate-raw'`: node:zlib on
 * Node, CompressionStream in a browser); `threshold` is the codec's own
 * default for the size under which a message goes plain.
 */
export interface Compressor {
  id: string;
  threshold?: number;
  /**
   * The byte size from which `encode` answers a promise (the built-in
   * codecs' `async` option), or null/absent for a synchronous codec. The
   * Node↔Node carriers — the broker binding, the backplane envelopes, a
   * Node WebSocket client — refuse a codec that declares it.
   */
  readonly async?: number | null;
  encode(bytes: Uint8Array): Uint8Array | Promise<Uint8Array>;
  decode(bytes: Uint8Array, maxOutput: number): Uint8Array | Promise<Uint8Array>;
}
/** Structural check for the `Compressor` contract. */
export declare function isCompressor(value: unknown): value is Compressor;

/**
 * A platform codec by name — the ids are CompressionStream's format names,
 * so Node and a browser negotiate the same one. `'deflate-raw'` is what
 * `compression: true` means and exists everywhere; `'zstd'` needs Node
 * 22.15+ / 23.8+ (a TypeError otherwise) and `'brotli'`/`'zstd'` only some
 * browsers (compression stays off in one that lacks the format).
 */
export type CompressionAlgorithm = 'deflate-raw' | 'brotli' | 'zstd';

/**
 * The codecs in effect on a connection, by id: what this side sends with
 * and what the peer does. The two may differ — each end sends with the
 * first codec of its own list the other announced.
 */
export interface NegotiatedCompression {
  readonly encode: string;
  readonly decode: string;
}

/**
 * `compression: true | { codec, threshold, async }` — off by default.
 * `true` takes the platform's raw deflate; `codec` names another platform
 * codec (`'zstd'`, `'brotli'`) or injects one (`zstdCompressor({ level })`,
 * `@alexify/wrpc/deflate` for a dictionary, your own); `threshold` is the byte size
 * under which a message goes plain (the codec's own default, 1 KiB on Node
 * and 4 KiB in a browser). `async` (Node, the platform codecs only — an
 * injected codec takes it on its own factory) hands a message of
 * `async.threshold` bytes or more (256 KiB) to zlib's threadpool instead
 * of deflating it on the event loop: the hand-off costs ~20 µs a call, so
 * below that size it only slows the message down (`bench/zlib-async.js`);
 * inflate stays synchronous at every size. Accepted on the WebTransport
 * and WebRTC carriers, which keep messages in order around a promise;
 * the Node↔Node carriers refuse it. A platform with no native codec and
 * nothing injected stays off.
 */
export interface CompressionOptions {
  /**
   * One codec, or a list in order of preference. Each end announces the
   * ids it holds and a sender compresses with the FIRST codec of its own
   * list the peer announced — so a list is the fallback (`['zstd',
   * 'deflate-raw']` still compresses for a peer without zstd), the two
   * directions choose independently, and a name the platform lacks is
   * skipped in a list rather than refused. On the backplane, which
   * negotiates nothing, an instance encodes with the head and decodes any
   * codec on the list: a change of codec is a rollout, not an outage.
   */
  codec?: CompressionAlgorithm | Compressor | ReadonlyArray<CompressionAlgorithm | Compressor>;
  threshold?: number;
  async?: boolean | { threshold?: number };
}

export {
  ConfigError,
  ArgumentError,
  ClosedError,
  ClosedErrorCode,
  ProtocolError,
  TransportError,
  TransportErrorCode,
  ErrorCode,
  WrpcError,
  WrpcErrorOptions,
} from './errors.js';

export interface ReadableOptions {
  highWaterMark?: number;
}

/** What the `event` transport dials: the worker that holds the connection, or a port to it. */
export type WorkerTarget = ServiceWorker | SharedWorker | Worker | MessagePort;

/**
 * The `worker` option: the worker itself, or a function asked for it on
 * every open — sync or async, and `null` when there is none to dial yet.
 */
export type WorkerSource =
  | WorkerTarget
  | (() => WorkerTarget | null | undefined | Promise<WorkerTarget | null | undefined>);

/**
 * What the streams of one connection have in their queues, where its carrier
 * can pause: kept in step by the streams it is handed to (`WrpcReadable`'s
 * `ledger`). Bytes, each queued chunk with what it costs to hold.
 */
export interface StreamLedger {
  /** Whose connection it is: its `maxStreamBuffer` is read each time it is asked. */
  owner: { maxStreamBuffer: number };
  /** What the streams somebody reads have queued. */
  readers: number;
  /** What the streams nobody reads yet have queued. */
  unread: number;
  /** The streams with a chunk that waits for the connection to have room. */
  waiting: Set<WrpcReadable>;
}

/**
 * Events: `'close'` — the stream is over, once, however that came about:
 * `status` and `error` say how. `'end'` and `'error'` are `pipe()`'s.
 */
export class WrpcReadable extends Emitter {
  id: string;
  name: string;
  size: number;
  /**
   * The chunks that wait for the reader, oldest first: a **snapshot**, built
   * when read — the stream's own queue is not reachable through it. Use
   * `queued` for the count.
   */
  readonly queue: Array<ArrayBufferView>;
  /** How many chunks wait for the reader. */
  readonly queued: number;
  /**
   * The name as a message may carry it: its first 64 characters, with
   * nothing that starts a line — the name is the sender's text.
   */
  readonly label: string;
  /**
   * Whether nothing happened to it since this was last asked — no reader
   * came, no byte arrived; or, for a stream whose sender is held — to a
   * limit (`onPace`), or by a socket paused while a chunk waits for its
   * connection to have room (`ledger`) — its reader took nothing of what
   * waited for it. What the sweep behind `streamIdleTimeout` asks of a
   * stream; asking moves its mark, so it is the feeder's to call.
   */
  idle(): boolean;
  /**
   * Whether its reader is behind by more than the mark: more chunks wait for
   * it than `highWaterMark`, or more bytes than two megabytes — with
   * `coming` bytes of a chunk on its way in. What a host asks before it
   * sums what its connection holds against `maxStreamBuffer`.
   */
  behind(coming?: number): boolean;
  /** How many chunks wait in `push()` for room in the queue. */
  readonly waiting: number;
  /**
   * What its sender was told it may send and its reader has not taken, in
   * bytes — no more than its `size`, and 0 for a stream no limit was said
   * for or one that is over. What a host takes off half its
   * `maxStreamBuffer` before it says another stream's limit.
   */
  readonly promised: number;
  /** False once the stream is over — closed, terminated or failed. Nothing pushed after that is kept. */
  streaming: boolean;
  /** `'active'`, `'closed'` (every announced byte was read) or `'terminated'` (cut short — see `error`). */
  status: string;
  /** Bytes its reader has taken so far. */
  bytesRead: number;
  /** Bytes its sender put in so far, read or not: held against `size`. */
  bytesReceived: number;
  /**
   * Why the stream failed, or null: its sender went past the announced
   * `size`, ended short of it, or — on a server — sent more into streams
   * nobody reads yet than `maxStreamBuffer` allows (`code` 413; 400
   * otherwise). The reader's iteration throws it and `toBlob()` rejects
   * with it.
   */
  error: (Error & { code: number }) | null;
  /**
   * True once anybody read from it: from then on its mark holds the sender
   * back where the carrier can be paused — a chunk past it waits in
   * `push()` — and its limit does where it cannot (`onPace`).
   */
  readonly consuming: boolean;
  /**
   * Who hears that the stream is over on this side before its sender ended
   * it — set by whoever feeds the stream and can reach its sender (a
   * client, a server), called once and dropped with the stream: with the
   * error of a stream that failed (`error` is set), or with what its reader
   * let go of it with — the reason given to `terminate()`, `null` for none.
   * Never called for a stream read to its end.
   */
  onCancel: ((error: (Error & { code: number }) | null) => void) | null;
  /**
   * Who tells the sender how far it may send — up to byte `limit` of the
   * stream — where nothing else holds it back: set, with `window`, by
   * whoever feeds the stream over a carrier it cannot pause, for a sender
   * whose announcement carried `pace`, and dropped with the stream. Called
   * once a reader is there, then each time half a window more was read, and
   * again after ten seconds for a reader that is slower than that. The
   * feeder's to set: a client and a server-side `Client` do, for the streams
   * they hand out.
   */
  onPace: ((limit: number) => void) | null;
  /**
   * With `onPace`: how many bytes past what was read the sender may go —
   * asked when a limit is due, with how far the stream's own reader has
   * taken its window (`reach`: two megabytes, doubled while it keeps up).
   * The feeder's to set.
   */
  window: ((reach: number) => number) | null;
  /**
   * What its connection's streams have queued, or null: set by whoever
   * feeds the stream over a carrier it CAN pause (a server over the built-in
   * WebSocket engine or WebTransport), one for all the streams of a
   * connection, and kept in step by the stream. A chunk then waits not only
   * for its own queue but for the connection — while this stream's reader
   * has something to take and the streams being read hold more than half of
   * `maxStreamBuffer`, or all of them more than the whole — and is let in
   * when any of them makes room.
   */
  ledger: StreamLedger | null;
  /**
   * How many chunks the queue takes before the next one waits for room (32,
   * or the `highWaterMark` option) — where a chunk waits at all
   * (`maxWaiting`). Two megabytes in the queue are the mark as well,
   * however few chunks they are. Nothing raises it: until 3.0 ten waiting
   * chunks did, one each.
   */
  highWaterMark: number;
  /**
   * How many chunks may wait for room at once — in the order they came, the
   * chunk after them failing the stream with `413`. Set by whoever feeds
   * the stream: `0` where nothing waits for `push()`, so a chunk is queued
   * as it comes and the feeder caps what the stream holds (a carrier that
   * cannot pause, every client); `Infinity` where the wait pauses the
   * sender's socket (a server over an engine that can); `1000` unless said.
   */
  maxWaiting: number;
  constructor(id: string, name: string, size: number, options?: ReadableOptions);
  /**
   * The feeding side. A chunk for a stream that is over is dropped
   * (`undefined`); the chunk that takes it past the announced `size` fails
   * the stream and rejects. Past the mark of a stream that has a reader it
   * resolves once there is room (`maxWaiting`), behind every chunk that
   * waited before it.
   */
  push(data: ArrayBufferView): Promise<ArrayBufferView | undefined>;
  finalize(writable: WritableLike): Promise<void>;
  /**
   * Feeds a node-style sink. A stream that fails destroys the sink with its
   * `error` (when the sink has a `destroy`), and emits `'error'` here only
   * for someone listening.
   */
  pipe<T extends WritableLike>(writable: T): T;
  toBlob(type?: string): Promise<Blob>;
  /**
   * The feeding side: the sender's `end`. Short of the announced `size`
   * the stream fails and this rejects at once; otherwise it resolves as
   * `close()` does.
   */
  end(): Promise<void>;
  /**
   * Resolves once the reader has all of it: every announced byte, an empty
   * stream once it has a reader at all, a failed one once a reader came to
   * be told why.
   */
  close(): Promise<void>;
  /**
   * Ends it now and quietly: the reader stops where it is, what is queued is
   * let go of, `error` stays null. A sender that asked to hear (a wRPC peer
   * newer than 2.0.1) is told, while bytes of the stream are still to come,
   * and stops sending: its writable closes with `message` and `code` — a
   * handler refusing an upload with something its uploader can show — or
   * with a plain `499` when none is given. Any other sender goes on to its
   * own end, and what it sends is dropped.
   */
  terminate(message?: string, code?: number): Promise<void>;
  /**
   * Ends it for its reader with an error it can see (`error`), `code` 400
   * unless given: what whoever FEEDS the stream calls for a sender that
   * broke its announcement, and the sender is answered that error. A reader
   * that wants to refuse a stream calls `terminate(message, code)`. Answers
   * the error; a stream already over is left as it is.
   */
  fail(message: string, code?: number): Error & { code: number };
  stop(force?: boolean): Promise<void>;
  /** The next chunk, or null once the stream is over. */
  read(): Promise<ArrayBufferView | null>;
  pull(): ArrayBufferView | undefined;
  /**
   * Fails the stream (`413`) and throws once as many chunks wait for room
   * as may (`maxWaiting`); nothing otherwise. `push()` asks it for a chunk
   * that is about to wait.
   */
  checkStreamLimits(): void;
  waitEvent(event: PropertyKey): Promise<unknown>;
  [Symbol.asyncIterator](): AsyncIterableIterator<ArrayBufferView>;
}

export interface Transport {
  send(packet: object): void;
  /** `false` means above the high-water mark: wait for 'drain'. `void` counts as accepted. */
  write(data: string | ArrayBufferView): boolean | void;
}

export class WrpcWritable extends Emitter {
  id: string;
  name: string;
  size: number;
  transport: Transport;
  /**
   * True once the stream was closed under its writer — the transport closed,
   * or the receiver ended the stream (then `error` says why): write() reports
   * false, no 'drain' follows, and `'close'` is announced. A stream already
   * ended (or terminated), with no 'drain' still owed, stops watching the
   * transport and stays false.
   */
  readonly closed: boolean;
  /**
   * Why the receiver ended the stream, or null: it refused the announcement
   * (`code` 429), the stream went past its announced `size` (400) or past
   * what the receiver holds unread (413), its reader let go of it (499,
   * `readable.terminate()`) or refused it with a reason of its own
   * (`readable.terminate(message, code)`). On a client it is the
   * {@link WrpcError} the server answered. A transport that closed leaves it
   * null.
   */
  error: (Error & { code: number }) | null;
  /**
   * Throws a `TypeError` for a `name` that is not a non-empty string or a
   * `size` that is not a non-negative integer of bytes — what
   * `createStream()` throws on both ends, before anything is announced.
   *
   * @param registry Where the owner of the transport looks the stream up
   *   when its receiver answers on its id — `createStream()` passes its own.
   *   The stream puts itself in, takes itself out when it is over, and
   *   announces itself with `cancel: true`: a receiver tells only a sender
   *   that asked that its reader let go.
   */
  constructor(
    id: string,
    name: string,
    size: number,
    transport: Transport,
    otel?: unknown,
    registry?: Map<string, WrpcWritable> | null,
  );
  init(): void;
  write(data: ArrayBufferView): boolean;
  /**
   * Writes every byte of `data` in pieces of `chunkSize` (64 KiB by
   * default), each when the transport takes it — a refused write waits for
   * `'drain'`. Resolves to whether all of it went: `false` once the
   * transport closed, or the stream was ended or terminated meanwhile.
   * Never rejects for a closed transport, and does not end the stream:
   * call `end()` after the last buffer.
   */
  writeAll(data: Uint8Array, chunkSize?: number): Promise<boolean>;
  end(): void;
  terminate(): void;
  /**
   * Ends the stream on its receiver's word: `closed` becomes true with
   * `error` set, `'close'` is announced, a writer waiting for `'drain'` is
   * released, and the `terminate` that lets the receiver forget the stream
   * goes out. What a client and a server-side `Client` call when an answer
   * arrives on the stream's id; a no-op on a stream that is already over.
   * `outcome` is what a host that counts streams hears of it: `'cancelled'`
   * for a receiver's word, `'stalled'` for a stream this end stopped itself.
   */
  cancel(error: Error & { code: number }, outcome?: 'cancelled' | 'stalled'): void;
  /**
   * The receiver's word on how far the stream may be sent: up to byte
   * `limit`. From there `write()` answers `false` — the chunk is sent all
   * the same — and `'drain'` follows once a later limit is past what went
   * and the transport is not full itself. Until a receiver says one, nothing
   * but the transport holds the stream back. The limit only moves forward;
   * what is no non-negative integer is ignored. What a client and a
   * server-side `Client` call when a `stream` packet of status `limit`
   * arrives on the stream's id: the transport owner's to call, not the
   * writer's.
   */
  pace(limit: number): void;
  /**
   * Whether its receiver holds the stream back and has said nothing for two
   * whole intervals — true at the third ask in a row — or has held it at one
   * limit for longer than `hold` ms, whatever it said meanwhile. What a
   * connection's sweep asks of every stream it sends, and stops with a `408`
   * when the answer is yes. Asking moves its count: it is the transport
   * owner's to call.
   */
  stalled(hold?: number): boolean;
  /**
   * Milliseconds the stream has stood at the limit that holds it — since it
   * got there, or since that limit last moved and left it held; 0 while
   * nothing holds it.
   */
  readonly stuck: number;
}

export interface BlobUploader {
  id: string;
  /**
   * Feeds the blob into its stream. Rejects with the server's reason when it
   * ends the stream under the upload (`WrpcError`, the code it answered),
   * with a `503` when the connection closes first. Once: a second call
   * rejects — create another uploader.
   */
  upload(): Promise<void>;
}

/**
 * One method's introspection descriptor — the raw `system/introspect` value
 * shape `use()` consumes. A structural mirror of the server-side MethodInfo
 * (index.d.ts); deliberately not imported across the two hand-maintained
 * declaration files.
 */
export interface WrpcMethodInfo {
  access: string;
  /** Present only on subscriptions; a client scaffolds a call otherwise. */
  kind?: 'subscription';
  meta?: Record<string, unknown>;
  signature?: Record<string, unknown>;
  /** The declarative REST mapping, when the procedure carries one. */
  http?: { method: string; path: string; status?: number };
  /** Input schema parts (params/querystring/body) for client pre-validation. */
  schema?: { params?: object; querystring?: object; body?: object };
}

declare class ClientTransport extends Emitter {
  /**
   * What the transport is called where one is named: a log line, the `from`
   * and `to` of `'transport-fallback'`, `extra.transport` of a hook.
   * `'custom'` for a class that does not say.
   */
  static readonly kind?: string;
  /**
   * @experimental How this transport carries `options.encryption`, checked
   * for every candidate before anything opens — plaintext is never a
   * fallback. `true`: a session transport (ws, wt), which runs the
   * handshake inside `open()` and MUST have `encryption` set by the time it
   * emits `'open'` — the client closes one that has not. `'request'`: each
   * request is sealed on its own (http, sse), which needs an option made
   * with a `serverKey`. `'keys'`: a keyring over a shared carrier (the
   * broker transport). Absent or `false`: the option is refused.
   */
  static encrypts?: boolean | 'request' | 'keys';
  /** @experimental The facts of the encrypted session once established — a `static encrypts = true` transport sets it before `'open'`. */
  encryption?: EncryptionInfo | null;
  /**
   * Whether the far end carries a stream's limit (`pace` on an announcement,
   * `status: 'limit'` back): `true` on every transport that reaches a wRPC
   * end directly — one that reads neither ignores the field and says
   * nothing — and on a worker's port only once its first pong said `pace`.
   * A transport of your own that fronts something else sets it `false`.
   */
  pacing: boolean;
  /**
   * The protocol revision this connection speaks: 2 by default (the carriers
   * 1.0 never had); a transport a 1.0 peer can be behind starts at 1 and
   * raises it once its peer said 2. A packet holding bytes leaves as a
   * framed message only at 2.
   */
  revision: 1 | 2;
  url: string;
  active: boolean;
  /** Stays open (WebSocket, port, SSE, data channel): carries subscriptions, cancel and streams. */
  persistent: boolean;
  /** Opts into the client's app-level ping/pong; the client owns the timers. */
  heartbeat: boolean;
  /**
   * The packet codec the client binds the transport with — a static one, or
   * the connection's own of a negotiated one once the server answered — or
   * null for JSON.
   */
  codec: WrpcCodec | WrpcConnectionCodec | null;
  /** The negotiated codec this transport offers on every open, or null. */
  negotiated?: WrpcNegotiatedCodec | null;
  /** False while a packet holding bytes leaves as JSON — the client's `attachments: false`, or a packet codec. */
  attachments: boolean;
  constructor(url: string);
  open(options?: WrpcClientOptions): Promise<void>;
  close(): void;
  /** Synchronous, unconditional: flips `active` and emits 'close' without a peer handshake. */
  terminate(): void;
  send(packet: object): void;
  /** Returns the flow-control signal when the wire has one (`false` = above the high-water mark, then 'drain'). */
  write(data: string | ArrayBufferView): boolean | void;
  /**
   * @experimental A packet as ONE unreliable datagram, where the wire has
   * them: true when it went out, false when it could not (no datagrams,
   * too large) — the core then sends it reliably. Only the `wt` transport
   * implements it.
   */
  writeUnreliable?(data: string): boolean;
  /** @experimental The largest datagram the wire carries; 0 or absent when it carries none. */
  maxDatagramSize?: number;
  online(): void;
  offline(): void;
}
export type { ClientTransport };

/** A transport as connect() takes it: the class, which connect() constructs. */
export interface ClientTransportClass {
  new (url: string, options?: any): ClientTransport;
  readonly kind?: string;
  /** @experimental See `ClientTransport.encrypts`. */
  readonly encrypts?: boolean | 'request' | 'keys';
}

/** The WebSocket transport: what connect() takes for a `ws://` or `wss://` url unless it is given another. */
export class ClientWsTransport extends ClientTransport {
  static readonly kind: 'ws';
  /** The subprotocol the server selected, once open. */
  protocol: string;
}

/**
 * Plain requests: what connect() takes for an `http://` or `https://` url
 * unless it is given another. Carries calls, batches and mapped endpoints;
 * no events, subscriptions or streams.
 */
export class ClientHttpTransport extends ClientTransport {
  static readonly kind: 'http';
}

/** @experimental Delivery options of a fire-and-forget event. */
export interface SendEventOptions {
  /**
   * Send as an unreliable datagram where the transport has them
   * (WebTransport) — lossy and unordered, for state a later event
   * supersedes: a cursor, a position. Reliable everywhere else, and where
   * the packet does not fit in one datagram.
   */
  unreliable?: boolean;
}

/**
 * The `ws` option of connect(): the outbound flow control of the WebSocket
 * transport, in a browser and in Node alike. A WebSocket takes whatever it
 * is sent, so the transport paces its writers itself: `write()` answers
 * `false` while the socket holds more than the high-water mark unsent
 * (`bufferedAmount`), and `'drain'` follows once it is back at the low one —
 * which is what a stream's `write()`, `writeAll()` and a Blob uploader wait
 * on.
 */
export interface WsTransportOptions {
  /** Bytes the socket holds unsent above which write() answers false (default 1 MiB). */
  highWaterMark?: number;
  /** Level at which 'drain' follows a refused write (default 256 KiB, never above `highWaterMark`). */
  lowWaterMark?: number;
  /**
   * How far `highWaterMark` may grow on a page whose timers are throttled
   * (default 16 MiB, never below `highWaterMark`). A WebSocket has no drain
   * event, so the socket is asked on a timer — and a hidden tab is granted
   * one timer a second, then one a minute: the mark doubles each time the
   * socket ran dry behind a late tick, so such a page sends more per tick,
   * and halves back, down to `highWaterMark`, once eight ticks in a row came
   * on time — the page is in front again. Said at debug as `ws.mark`. Equal
   * to `highWaterMark`, the mark never grows.
   */
  maxHighWaterMark?: number;
}

/** @experimental The `wt` option of connect(), and ClientWtTransport's constructor options. */
export interface WtTransportOptions {
  /** `new WebTransport(url, init)` — an implementation; the global one by default. */
  WebTransport?: new (url: string, init?: object) => unknown;
  serverCertificateHashes?: Array<{ algorithm: string; value: BufferSource | string }>;
  congestionControl?: 'default' | 'throughput' | 'low-latency';
  allowPooling?: boolean;
  requireUnreliable?: boolean;
  /** Application protocols to offer (`WT-Available-Protocols`), where the browser supports them. */
  protocols?: Array<string>;
  /** Outbound bytes queued on the control stream before write() answers false (default 1 MiB). */
  highWaterMark?: number;
  /** Queue level under which 'drain' fires (default 256 KiB). */
  lowWaterMark?: number;
  /**
   * Outbound bytes queued before the session is terminated for a server
   * that never drains (default 64 MiB; 0 = off) — the cap behind the
   * high-water mark.
   */
  maxBackpressure?: number;
  /** The largest inbound message accepted (default 16 MiB); past it the session is hung up. */
  maxMessage?: number;
  /**
   * How long `close()` waits for the control stream to take what was
   * already written before it closes the session (ms, default 1000).
   */
  closeTimeout?: number;
  /**
   * @experimental Per-message compression on the control stream, off by
   * default; connect()'s own `compression` wins over this one. Negotiated
   * through the capabilities message: on only once the server named the
   * same codec.
   */
  compression?: boolean | CompressionOptions;
}

/**
 * @experimental The WebTransport client transport — `transport: 'wt'`,
 * registered in the base entry. One client-opened bidirectional stream (the
 * control stream) carries every packet and stream chunk under a
 * length-prefixed framing; the session comes from `globalThis.WebTransport`
 * or `options.wt.WebTransport`. Declared headers and meta ride the connect
 * URL exactly as on ws (the CONNECT request cannot carry them), and cookies
 * do not travel at all — a WebTransport CONNECT sends no credentials, so
 * sessions need a bearer or payload token transport.
 */
declare class ClientWtTransport extends ClientTransport {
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
// A type, not a value: the class is reached through `WrpcClient.transport.wt`
// and connect({ transport: 'wt' }), never imported (the barrels export none).
export type { ClientWtTransport };

export class WrpcClient<Api = UntypedApi> extends Emitter {
  /**
   * `'rooms-left'`: the server took the connection out of rooms a call joined
   * for an identity that is over (see {@link RoomsLeft}). Without a listener
   * the event is an `'unhandled-event'`, as an older client sees it.
   */
  on(eventName: 'rooms-left', listener: (left: RoomsLeft) => void): void;
  on(eventName: PropertyKey, listener: (value: any) => void): void;
  static connections: Set<WrpcClient>;
  static isOnline: boolean;
  static online(): void;
  static offline(): void;
  static initialize(): void;
  /**
   * With a contract — `WrpcClient.connect<Api>(url)` — the whole `api` is
   * typed. Without one it behaves exactly as it always did. See
   * {@link connect}, which is the same call under a name that reads better
   * with a type argument.
   */
  static connect<Api = UntypedApi>(url: string, options?: WrpcClientOptions): Promise<WrpcClient<Api>>;
  static transport: {
    ws: new (url: string) => ClientTransport;
    http: new (url: string) => ClientTransport;
    /** The worker transport; `connect(url, { worker })` builds one per client. */
    event: (new (url: string) => ClientTransport) & {
      /**
       * @deprecated A class-level singleton that `connect()` no longer uses —
       * each `connect({ worker })` builds its own transport, so the one
       * returned here belongs to no client. Use `new WrpcClient.transport.event(url)`.
       */
      getInstance(url: string): ClientTransport;
    };
    /** Registered by `@alexify/wrpc/webrtc`; `connect('webrtc:<peer>', { transport: 'webrtc', link })`. */
    webrtc?: new (url: string, options?: object) => ClientTransport;
    /**
     * @experimental WebTransport (HTTP/3), in the base entry: `connect(url,
     * { transport: ['wt', 'ws'], wt: { serverCertificateHashes } })`.
     */
    wt: typeof ClientWtTransport;
    /** Late registration — how the sse subpath (and tests) add transports. */
    [name: string]: unknown;
  };

  url: string;
  /**
   * The loaded units. A method is a function for a call and a
   * {@link SubscriptionMethod} for a subscription — a subscription answers
   * with a stream, so it is not callable.
   *
   * With a contract type this is {@link TypedApi}; note that it types what
   * the contract DECLARES, not what has been `load()`ed yet — a unit read
   * before its `load()` is `undefined` at runtime.
   */
  api: TypedApi<Api>;
  readonly active: boolean;
  /** True once a refused credential signed this client out, until a sign-in. */
  readonly signedOut: boolean;
  /**
   * Signs in again on the live connection — the `authenticate` hook, the
   * credential read again — leaving the signed-out state and re-opening the
   * feeds a refresh still owed.
   */
  reauthenticate(): Promise<void>;
  /** @experimental The facts of this connection's encrypted session, or null when it is not one. */
  readonly encryption: EncryptionInfo | null;
  /**
   * The protocol revision of the current connection (protocol.md#versioning):
   * 2 when the peer reads framed messages, so bytes travel as bytes; 1 when
   * it is a 1.0 peer — or this client opted out with `attachments: false`, or
   * the transport is SSE, which is text-only — and bytes travel as the JSON
   * 1.0 made of them (`{ "0": 137, … }`).
   */
  readonly revision: 1 | 2;
  /**
   * The packet codec of the current connection: a static one, the codec a
   * negotiated one opened for this connection (`token`, `form`), or null for
   * JSON — what the server picked, or nothing in common.
   */
  readonly codec: WrpcCodec | WrpcConnectionCodec | null;
  /**
   * Whether the connection carries a stream's limit: a stream this client
   * sends asks to be told one (`pace` on its announcement) and one it
   * receives is told one only where this is true. False behind a worker of
   * an older release, which carries none.
   */
  readonly pacing: boolean;

  constructor(url: string, transport: ClientTransport, options?: WrpcClientOptions);
  /** Reconnect attempts made since the last successful open. */
  readonly attempt: number;
  /** Adds a hook, for what starts from here on. */
  addHook<Phase extends keyof ClientHooks>(
    phase: Phase,
    hook: Exclude<ClientHooks[Phase], ReadonlyArray<any> | undefined>,
  ): this;

  open(): Promise<void>;
  close(): void;
  load(...units: Array<Extract<keyof Api, string>>): Promise<void>;
  /**
   * One call by wire target ('unit/name', 'unit.vN/name'), no scaffolding —
   * the escape hatch for a method whose unit has not been load()ed, which is
   * every method inside an `authenticate` hook on a first connect. No
   * client-side pre-validation, no REST leg. Deliberately untyped: `api` is
   * the typed surface.
   */
  call(method: string, args?: unknown, options?: CallOptions): Promise<unknown>;
  /**
   * Static introspection: scaffolds units from an introspection artifact
   * (the raw `system/introspect` shape, e.g. generated by
   * `wrpc types --schema`) with no wire traffic. Synchronous and usable
   * before open(). A unit already load()ed is skipped (dynamic wins);
   * static units are never re-introspected on reconnect.
   */
  use(introspection: Record<string, Record<string, WrpcMethodInfo>>): this;
  getStream(id: string): WrpcReadable | WrpcWritable;
  /**
   * Opens a stream towards the server and announces it. Throws an
   * `ArgumentError` for a name or a size that is none, and a `WrpcError` of
   * `429` (`Too many open streams`) once `maxOutboundStreams` of them are
   * open; `createBlobUploader()` throws the same.
   */
  createStream(name: string, size: number): WrpcWritable;
  createBlobUploader(blob: Blob): BlobUploader;
  send(packet: object): void;
  /** Fire-and-forget event to the server; `name` is 'unit/event'. */
  sendEvent<Name extends ClientSendName<Api> | (string & {})>(
    name: Name,
    data?: ClientSendData<Api, Name>,
    options?: SendEventOptions | null,
  ): void;
  /**
   * Registers the answer this client gives when the server asks `name`
   * ('unit/event') — the receiving half of the server's `client.ask()` and
   * `Broadcast.ask()`. One responder per name: a duplicate registration
   * throws. Client-level rather than per-unit on purpose — unit objects
   * carry server-named methods, where a method called 'respond' would
   * collide.
   */
  respond<Name extends ServerEventName<Api> | (string & {})>(
    name: Name,
    handler: (data: ServerEventData<Api, Name>) => ServerEventAnswer<Api, Name> | Promise<ServerEventAnswer<Api, Name>>,
  ): void;
  unrespond(name: string): boolean;
  /** Sends whatever calls are waiting to be batched. Safe to call anytime. */
  flush(): void;
  /** The transport's flow-control signal, passed through (see ClientTransport.write). */
  write(data: string | ArrayBufferView): boolean | void;
}

/** The object form of the `refresh` option. */
export interface RefreshOptions {
  handler: RefreshHook;
  /** The refusal codes that run it; default `[401]`. */
  on?: Array<number>;
  /** The codes of the refresh's own failure that sign out; default `[401, 403]`. */
  fatal?: Array<number>;
  /** Attempts of a run and their growing wait; `false` is one attempt. Default 5, 500 ms to 30 s. */
  retry?: false | { attempts?: number; minDelay?: number; maxDelay?: number; factor?: number; jitter?: boolean };
  /** How long the breaker rests the refresh after a run that failed for now; default 60000, 0 none. */
  cooldown?: number;
  /** What a run that failed for now ends in: `'wait'` (default) or `'signOut'`. */
  onExhausted?: 'wait' | 'signOut';
}

/**
 * What `'rooms-left'` hands its listener (the `system/rooms-left` event): the
 * rooms the server took this connection out of — rooms a call joined for an
 * identity that is over (`context.join`) — and the refusal that ended it.
 * Starts no refresh and no sign-out: joining again is the application's.
 */
export interface RoomsLeft {
  rooms: Array<string>;
  /** `401` — `reason` `revoked`, `expired` or `invalid` — or `403` `forbidden`. */
  code: number;
  reason?: string;
}

/** Why a client signed out. */
export interface SignOutInfo {
  /**
   * `'revoked'` (the server ended the session), `'refresh'` (it refused the
   * credential), `'authenticate'` (a reconnect's `authenticate` was refused),
   * `'refresh-unavailable'` (`onExhausted: 'signOut'`).
   */
  reason: 'revoked' | 'refresh' | 'authenticate' | 'refresh-unavailable';
  error: unknown;
}

/**
 * Runs once for all concurrent refusals; receives the FIRST refusal's error.
 * A throw makes every waiting call surface its own original refusal.
 */
export type RefreshHook = (client: WrpcClient<any>, error: unknown) => unknown;

/**
 * Truncated exponential backoff with full jitter:
 * `delay = random(0, min(maxDelay, minDelay * factor ** attempt))`.
 */
export interface ReconnectOptions {
  /** First retry window in ms; default 2000. */
  minDelay?: number;
  /** Cap in ms; default 30000. */
  maxDelay?: number;
  /** Window growth per attempt; default 2. */
  factor?: number;
  /** Spread the delay over the whole window; default true. */
  jitter?: boolean;
  /** Attempts before giving up and emitting 'reconnect-failed'. */
  retries?: number;
  /**
   * How long (ms) an open connection must SURVIVE before the attempt
   * counter resets. A TCP/WS open proves nothing by itself: an
   * accept-then-drop peer would otherwise pin every client at minDelay
   * forever. Default: minDelay. 0 restores the old reset-on-open behavior.
   */
  stableAfter?: number;
}

/**
 * App-level heartbeat: `{ type: 'ping' }` out, `{ type: 'pong' }` back.
 * A browser WebSocket exposes no protocol ping, so this is the only way to
 * notice a connection that died without a close frame — and a port to a
 * worker says nothing when its worker is gone. Every persistent transport
 * takes one (a page behind a worker pings the worker, which answers
 * itself); `false` disables it. A deadline that fires a whole `timeout`
 * late was slept through, and is asked once more before the connection is
 * given up.
 */
export interface HeartbeatOptions {
  /** Milliseconds between pings; default 30000. */
  interval?: number;
  /** Milliseconds to wait for the pong before reconnecting; default 10000. */
  timeout?: number;
}

/**
 * Call batching: several calls issued in the same tick travel as ONE frame
 * (a JSON array). Only `call` packets batch — a ping, a cancel or an
 * unsubscribe is a control packet whose whole point is to arrive now.
 */
export interface BatchOptions {
  /** 'microtask' (default) or a delay in ms. */
  flush?: 'microtask' | number;
  /** Packets per frame before an early flush; default 16. */
  maxSize?: number;
  /** Bytes per frame before an early flush; default 65536. */
  maxBytes?: number;
}

export interface CallOptions {
  /** Aborting sends `{type:'cancel'}` and rejects with code 499. */
  signal?: AbortSignal;
  /**
   * Per-call metadata, carried as the packet's optional `meta` field and
   * surfaced server-side as `context.callMeta`. Deliberately outside schema
   * validation. On a mapped REST leg there is no packet, so it merges over
   * the connection bag and travels as request headers instead — per-call
   * winning a key collision.
   *
   * Handed to the wire VERBATIM: unlike `withMeta`, this escape hatch does
   * not kebab-normalize keys. It is the raw seam the auth hooks write
   * against; prefer `withMeta` unless you need that.
   */
  meta?: Record<string, unknown>;
  /**
   * Per-call deadline in ms, overriding the connection-wide `callTimeout`.
   * Rides the packet as an additive `timeout` field, so the server SHORTENS
   * the procedure's own budget to match (the gRPC-deadline shape — a
   * caller's budget can only tighten, never widen, the server's limit).
   * Expiry rejects with the coded 408 `WrpcError`. Not yet carried on the
   * mapped REST leg, where the connection-wide timeout semantics apply.
   */
  timeout?: number;
  /**
   * `false` leaves this call out of the client's `retry`: its refusal rejects
   * at once. The only value — the policy is one, the client's. A `refresh` is
   * no retry, and answers for a refused credential as ever.
   */
  retry?: false;
}

/**
 * Opt-in retry of calls and subscriptions: a call refused with a listed code
 * is re-issued (fresh packet id) after a truncated-exponential, jittered
 * backoff, up to `attempts` extra tries. `true` takes the defaults. Off by
 * default, and deliberately NOT a buffer: nothing is queued while offline — a
 * failure is retried on the caller's own promise, visibly. Scope
 * non-idempotent procedures away from the trigger codes, or make a call with
 * `retry: false` ({@link CallOptions}).
 *
 * A subscription that ended with a listed code, when it was opened or later,
 * is opened again after the same backoff, from the last eventId it saw; its
 * callbacks stay silent meanwhile. Its attempts are counted anew once it is
 * open: a value came, or `callTimeout` passed without a refusal.
 */
export interface RetryOptions {
  /** Extra attempts after the first failure; default 2. `Infinity` for no limit. */
  attempts?: number;
  /** Codes that trigger a retry; default `[503]` (the coded dead-connection/draining refusals). */
  on?: Array<number>;
  /** First backoff window in ms; default 200. */
  minDelay?: number;
  /** Cap in ms; default 2000. */
  maxDelay?: number;
  /** Window growth per attempt; default 2. */
  factor?: number;
  /** Spread the delay over the whole window; default true. */
  jitter?: boolean;
}

/** A live subscription, as seen by the caller that opened it. */
export interface Subscription {
  readonly id: string;
  /** The last tracked eventId seen; what a reconnect resumes from. */
  readonly lastEventId: string | undefined;
  readonly closed: boolean;
  unsubscribe(): boolean;
}

export interface SubscribeOptions<Data = any> {
  /** Where to resume from; the server decides what that means. */
  lastEventId?: string;
  onData?(data: Data): void;
  /**
   * The subscription died: the handler threw, or the server refused it. For a
   * code of the client's `retry`, once the last attempt was refused.
   */
  onError?(error: WrpcError): void;
  /**
   * The subscription ended cleanly — the handler finished, or
   * {@link WrpcClient.close} took the whole client down under it.
   *
   * Exactly one of `onEnd`/`onError` fires, and only for an ending the caller
   * did not ask for: calling `unsubscribe()` yourself is silent, because you
   * already know. A reconnect is not an ending either, nor is a refusal the
   * client's `retry` goes on after — the client re-opens its subscriptions
   * from the last eventId it saw.
   */
  onEnd?(): void;
}

export interface IterateOptions<Data = any> extends SubscribeOptions<Data> {
  /** Aborting unsubscribes and ends the iterator. */
  signal?: AbortSignal;
  highWaterMark?: number;
}

/** What `client.api[unit][method]` is when the method is a subscription. */
export interface SubscriptionMethod {
  readonly kind: 'subscription';
  subscribe(args?: object, options?: SubscribeOptions): Subscription;
  iterate(args?: object, options?: IterateOptions): AsyncIterableIterator<any> & { subscription: Subscription };
}

// ---------------------------------------------------------------------------
// Contract-first typed client
//
// The contract is written ONCE, as an ordinary TypeScript interface, and
// threaded through `connect<Api>()`. Nothing is generated and nothing is
// checked at runtime: these types describe the api the server already
// introspects, so they buy autocompletion and a compile error on a typo —
// not a guarantee that the server agrees. (`wrpc types`, the codegen CLI,
// writes exactly this shape of interface FROM a running server.)
//
//   interface Api {
//     chat: {
//       send(args: { text: string }): Promise<{ id: string }>;
//       onMessage: SubscriptionContract<{ room: string }, { text: string }>;
//     };
//     'auth.v1': { signIn(args: { login: string }): Promise<{ token: string }> };
//   }
//
//   const client = await connect<Api>('wss://host');
//   await client.load('chat');
//   const { id } = await client.api.chat.send({ text: 'hi' });

/**
 * Declares a contract member as a subscription rather than a call: it answers
 * with a stream, so on the client it becomes a {@link TypedSubscriptionMethod}
 * (`subscribe`/`iterate`) instead of something callable.
 *
 * Declaration-only — there is no runtime value to construct, and the phantom
 * key exists so a plain object type can never be mistaken for one. (The
 * `~`-prefixed key is the same idiom Standard Schema uses for `~standard`.)
 * Not to be confused with {@link Subscription}, which is the live handle
 * `subscribe()` hands back.
 */
export interface SubscriptionContract<Args = void, Data = unknown> {
  readonly '~wrpc.subscription': (args: Args) => Data;
}

/**
 * No contract given: `api` keeps the loose, runtime-shaped record it has
 * always had, so nothing about an untyped client changes.
 */
export type UntypedApi = Record<string, Record<string, any>>;

/**
 * `any` has to be caught before any conditional type sees it: `any extends X`
 * matches BOTH branches, which would turn an untyped unit into a union of
 * "callable" and "subscription" and make it neither.
 */
export type IsAny<T> = 0 extends 1 & T ? true : false;

/** `[args]` when args are required, `[args?]` when the contract says `void`. */
export type ContractArgs<Args, Rest extends Array<unknown>> = [Args] extends [void]
  ? [args?: Args, ...rest: Rest]
  : [args: Args, ...rest: Rest];

/**
 * What an unusable contract member maps to. A wrpc procedure receives exactly
 * ONE args object, so a member declared with two parameters (or a rest
 * parameter, or as something that is not a function at all) cannot be called:
 * slot 1 on the client is {@link CallOptions}, not a second argument. The text
 * is what the compiler quotes back at the call site.
 */
export type InvalidContractMember = ['wrpc: a contract member is `(args) => Promise<T>` or a SubscriptionContract'];

/**
 * A contract member's parameters, as the client takes them.
 *
 * A zero-argument member KEEPS its args slot: `#scaffold` builds
 * `(args = {}, options = {})`, so slot 0 is always the wire args. Collapsing
 * the tuple would make `ping({ signal })` compile and then ship `{"signal":{}}`
 * to the server as the procedure's arguments, silently dropping the
 * cancellation the caller asked for — `ping(undefined, { signal })` is the
 * spelling that works.
 */
export type TypedParams<Params extends Array<unknown>> = Params extends readonly []
  ? [args?: undefined]
  : Params extends readonly [unknown?]
    ? Params
    : [args: InvalidContractMember];

/** What a subscription member of a contract becomes on the client. */
export interface TypedSubscriptionMethod<Args, Data> {
  readonly kind: 'subscription';
  subscribe(...params: ContractArgs<Args, [options?: SubscribeOptions<Data>]>): Subscription;
  iterate(
    ...params: ContractArgs<Args, [options?: IterateOptions<Data>]>
  ): AsyncIterableIterator<Data> & { subscription: Subscription };
}

/**
 * One contract member, translated. A call keeps its declared parameters and
 * gains the trailing {@link CallOptions} the client accepts, which is what
 * carries `{ signal }`; its result is awaited, since the wire always answers
 * with a promise whether the handler did or not.
 */
export type TypedMethod<T> =
  IsAny<T> extends true
    ? any
    : T extends SubscriptionContract<infer Args, infer Data>
      ? TypedSubscriptionMethod<Args, Data>
      : T extends (...args: infer Params) => infer Result
        ? TypedCallMethod<TypedParams<Params>, Awaited<Result>>
        : InvalidContractMember;

/**
 * A callable contract member: the call itself, plus `withMeta` — the bound
 * variant that stamps every call it makes with per-call metadata. Keys are
 * kebab-normalized once at bind time, so a bound method costs no more per
 * invocation than an unbound one.
 */
export type TypedCallMethod<Params extends Array<unknown>, Result> = {
  (...args: [...Params, options?: CallOptions]): Promise<Result>;
  withMeta(meta: Record<string, unknown>): (...args: [...Params, options?: CallOptions]) => Promise<Result>;
};

// ---------------------------------------------------------------------------
// Typed events — declarations only, zero runtime bytes.
//
// Two reserved contract keys close the realtime typing gap:
//
//   interface Api {
//     chat: {
//       send(args: { text: string }): Promise<{ id: string }>;
//       // server -> client: what `api.chat.on(...)` delivers, and what the
//       // server's ask (`client.respond`) carries. Function form encodes the
//       // ask's answer type; a bare payload type works for fire-and-forget.
//       events: {
//         message: (data: { text: string; from: string }) => void;
//         confirm: (data: { id: string }) => boolean;
//       };
//       // client -> server: what `client.sendEvent('chat/typing', ...)`
//       // carries (the router's inbound `on` handlers receive it).
//       sends: { typing: { on: boolean } };
//     };
//   }
//
// Both keys are stripped from the method map (they are declarations, not
// procedures) and neither exists at runtime.

/** The `events` map a unit declared, or `never`. */
export type UnitEvents<Unit> = Unit extends { events: infer Events } ? Events : never;

/** A declared event's listener: function form kept, payload form wrapped. */
export type EventListenerOf<T> = T extends (data: infer Data) => any ? (data: Data) => void : (data: T) => void;

/** A declared event's payload, whichever form declared it. */
export type EventDataOf<T> = T extends (data: infer Data) => any ? Data : T;

/**
 * The unit-object emitter surface, narrowed to the declared event names —
 * what a unit becomes instead of the bare {@link Emitter} once its contract
 * declares `events`. Runtime-compatible: the unit object IS an Emitter.
 */
export interface TypedUnitEmitter<Events> {
  emit(eventName: PropertyKey, value?: unknown): Promise<void>;
  on<Name extends keyof Events & string>(name: Name, listener: EventListenerOf<Events[Name]>): void;
  once<Name extends keyof Events & string>(name: Name, listener: EventListenerOf<Events[Name]>): void;
  off<Name extends keyof Events & string>(name: Name, listener?: EventListenerOf<Events[Name]>): void;
  clear(eventName?: PropertyKey): void;
  listeners(eventName: PropertyKey): Array<(value: any) => void>;
  listenerCount(eventName: PropertyKey): number;
  eventNames(): Array<PropertyKey>;
}

/** Every `unit/event` name the contract declares under `events`. */
export type ServerEventName<Api> = {
  [Unit in keyof Api & string]: [UnitEvents<Api[Unit]>] extends [never]
    ? never
    : `${Unit}/${keyof UnitEvents<Api[Unit]> & string}`;
}[keyof Api & string];

/** The payload of one declared server event, by its `unit/event` name. */
export type ServerEventData<Api, Name> = Name extends `${infer Unit}/${infer Event}`
  ? Unit extends keyof Api
    ? Event extends keyof UnitEvents<Api[Unit]>
      ? EventDataOf<UnitEvents<Api[Unit]>[Event]>
      : unknown
    : unknown
  : unknown;

/** What a responder may answer a declared ask with (function form only). */
export type ServerEventAnswer<Api, Name> = Name extends `${infer Unit}/${infer Event}`
  ? Unit extends keyof Api
    ? Event extends keyof UnitEvents<Api[Unit]>
      ? UnitEvents<Api[Unit]>[Event] extends (data: any) => infer Answer
        ? Answer
        : unknown
      : unknown
    : unknown
  : unknown;

/** Every `unit/event` name the contract declares under `sends`. */
export type ClientSendName<Api> = {
  [Unit in keyof Api & string]: Api[Unit] extends { sends: infer Sends } ? `${Unit}/${keyof Sends & string}` : never;
}[keyof Api & string];

/** The payload of one declared client→server event. */
export type ClientSendData<Api, Name> = Name extends `${infer Unit}/${infer Event}`
  ? Unit extends keyof Api
    ? Api[Unit] extends { sends: infer Sends }
      ? Event extends keyof Sends
        ? EventDataOf<Sends[Event]>
        : unknown
      : unknown
    : unknown
  : unknown;

/**
 * One contract unit, translated.
 *
 * `on` is dropped: a unit IS an {@link Emitter} at runtime, so `api.chat.on`
 * has to stay the listener registration. Mapping a contract key called `on`
 * would shadow it with an overload — and an *optional* one reduces the whole
 * intersection to `never`, which turns every member access on that unit into
 * an error pointing nowhere. `events` and `sends` are the reserved typed-
 * event declarations above — never procedures.
 */
export type TypedUnit<Unit> =
  IsAny<Unit> extends true
    ? Record<string, any>
    : {
        [Method in keyof Unit as Method extends 'on' | 'events' | 'sends' ? never : Method]: TypedMethod<Unit[Method]>;
      };

/**
 * The whole contract, translated. Each unit is also an {@link Emitter} — that
 * is where server → client events for the unit arrive; a unit that declares
 * `events` gets the narrowed {@link TypedUnitEmitter} instead.
 */
export type TypedApi<Api> = {
  [Unit in keyof Api]: ([UnitEvents<Api[Unit]>] extends [never] ? Emitter : TypedUnitEmitter<UnitEvents<Api[Unit]>>) &
    TypedUnit<Api[Unit]>;
};

/**
 * The first parameter of a parameter tuple. Projected from the tuple rather
 * than inferred from `(args: infer A) => any`, because a zero-parameter
 * function IS assignable to a one-parameter target — so that inference
 * succeeds with `unknown` where the honest answer is `void`.
 */
export type FirstArg<Params extends Array<unknown>> = Params extends readonly []
  ? void
  : Params extends readonly [infer Arg]
    ? Arg
    : Params extends readonly [(infer Arg)?]
      ? Arg | undefined
      : Params extends readonly [infer Arg, ...Array<any>]
        ? Arg
        : void;

/**
 * The argument type of a contract member, call or subscription — declared
 * ({@link SubscriptionContract}) or already mapped
 * ({@link TypedSubscriptionMethod}).
 */
export type InferArgs<T> =
  T extends SubscriptionContract<infer Args, any>
    ? Args
    : T extends TypedSubscriptionMethod<infer Args, any>
      ? Args
      : T extends (...args: infer Params) => any
        ? FirstArg<Params>
        : void;

/** What a contract member answers with: a call's result, a subscription's value. */
export type InferResult<T> =
  T extends SubscriptionContract<any, infer Data>
    ? Data
    : T extends TypedSubscriptionMethod<any, infer Data>
      ? Data
      : T extends (...args: Array<any>) => infer Result
        ? Awaited<Result>
        : never;

/**
 * Opens a connection. The same call as {@link WrpcClient.connect}, spelled as
 * a function because that is where the contract type argument reads naturally:
 * `connect<Api>('wss://host')`. Without one, the client is untyped exactly as
 * before.
 */
export declare function connect<Api = UntypedApi>(url: string, options?: WrpcClientOptions): Promise<WrpcClient<Api>>;

/**
 * What the hooks of one attempt share — a call, a feed, an event or an ask,
 * tried once: a retry, a call after a refresh and a feed opened again are
 * each another. The client's half of a server's `Context`: a function that
 * serves both ends reads `role`, `method`, `callMeta`, `signal`, `state`,
 * `log` on either.
 */
export interface ClientHookContext {
  readonly client: WrpcClient<any>;
  /** `'caller'` for what this client calls and sends, `'handler'` for an ask it answers and an event it hears. */
  readonly role: 'caller' | 'handler';
  /** 1 for the first try. */
  readonly attempt: number;
  readonly method: string;
  readonly callMeta: Readonly<Record<string, unknown>>;
  /** The call's own `signal`, where its caller gave one. */
  readonly signal: AbortSignal | null;
  /** The attempt's own: what one phase leaves for the next. */
  state: Record<string, any>;
  /** Who the `principal` option says the user is; null without one. */
  principal: Principal | null;
  readonly log: Record<'debug' | 'info' | 'warn' | 'error', (entry: object, message?: string) => void>;
  /** A server's, inside a host framework. */
  readonly request: null;
}

/** Which packet this is: what is sent, in `onSend`; what an attempt came to, in the last phases. */
export interface ClientAnswerHead {
  readonly type: 'call' | 'subscribe' | 'event' | 'callback' | 'end';
  readonly id: string | null;
  readonly error?: { readonly code: number };
}

/** One phase of a client's lifecycle: `Payload` in, and what it may answer in its place. */
export type ClientHook<Payload, Answer = unknown> = (
  context: ClientHookContext,
  payload: Payload,
  extra: HookExtra,
) => Answer | undefined | void | Promise<Answer | undefined | void>;

/** The phases of a client's invocations, with the arguments a server's have. */
export interface ClientInvocationHooks {
  /** An attempt begins, or a message arrived. */
  onRequest?: ClientHook<RequestHead> | Array<ClientHook<RequestHead>>;
  /** A feed is opened; `onUnsubscribe` follows it, whatever ended the attempt. */
  onSubscribe?: ClientHook<RequestHead> | Array<ClientHook<RequestHead>>;
  onUnsubscribe?:
    | ClientHook<{ type: 'end'; id: string; error?: { message: string; code: number } }>
    | Array<ClientHook<{ type: 'end'; id: string; error?: { message: string; code: number } }>>;
  /** What came in, before it is parsed: a result, a value, an error; for a handler, the data. */
  preParsing?:
    | ClientHook<string | Uint8Array | null, string | Uint8Array | null>
    | Array<ClientHook<string | Uint8Array | null, string | Uint8Array | null>>;
  /** Before the args are checked by `validatorCompiler`; a caller's args are a copy of its own. */
  preValidation?: ClientHook<any> | Array<ClientHook<any>>;
  /** Before the request is written, or the responder or the listeners run. */
  preHandler?: ClientHook<any> | Array<ClientHook<any>>;
  /** The args, or a responder's result; returning a value replaces it. */
  preSerialization?: ClientHook<any> | Array<ClientHook<any>>;
  /** The text that leaves — a frame where it holds bytes; returning another replaces it. */
  onSend?: SendingHook | Array<SendingHook>;
  onResponse?: ClientHook<ClientAnswerHead> | Array<ClientHook<ClientAnswerHead>>;
  /** In its place, where the caller took the call back or the connection closed. */
  onRequestAbort?: ClientHook<ClientAnswerHead> | Array<ClientHook<ClientAnswerHead>>;
  /** Any failure, before its caller hears of it. */
  onError?: ClientHook<any> | Array<ClientHook<any>>;
  /** A 408, before `onError`: this client's own deadline, or the server's answer. */
  onTimeout?: ClientHook<any> | Array<ClientHook<any>>;
}

export type SendingHook = (
  context: ClientHookContext,
  head: ClientAnswerHead,
  payload: string | Uint8Array | null | undefined,
  extra: HookExtra,
) => string | Uint8Array | null | undefined | void | Promise<string | Uint8Array | null | undefined | void>;

/**
 * The connection is there: awaited by `connect()`, and by the feeds and
 * units a reconnect restores. Bounded by `connectTimeout`; one that fails is
 * a `hook.error` line, and the connection stays.
 */
export type ClientConnectHook = (
  client: WrpcClient<any>,
  info: { reconnected: boolean; attempts: number },
) => unknown | Promise<unknown>;

/** The connection is gone; `reconnecting`: the client goes on trying. Observational. */
export type ClientDisconnectHook = (
  client: WrpcClient<any>,
  info: { reconnecting: boolean },
) => unknown | Promise<unknown>;

export interface ClientHooks extends ClientInvocationHooks {
  onConnect?: ClientConnectHook | Array<ClientConnectHook>;
  onDisconnect?: ClientDisconnectHook | Array<ClientDisconnectHook>;
}

export interface WrpcClientOptions {
  /**
   * Lifecycle hooks: the phases a server's invocations have, for what this
   * client calls and what it answers. An error one of them throws fails the
   * call it was run for, and is neither retried nor refreshed for.
   */
  hooks?: ClientHooks;
  /**
   * How events wait for the hooks of the ones before them, where there are
   * hooks: `'all'` (default) one queue a direction, `'event'` one per event
   * name, `'none'`, or a function answering the queue's key (null: none).
   * `in`/`out` set the directions apart; `limit` (1024) bounds what waits,
   * and `drop` says which event goes past it.
   */
  eventOrder?: EventOrderMode | ({ in?: EventOrderMode; out?: EventOrderMode } & EventOrderLimits);
  /**
   * Milliseconds a call may await its answer before rejecting with a coded
   * 408 `WrpcError` ('Request timeout'); default 7000.
   */
  callTimeout?: number;
  /**
   * Milliseconds a stream from the server may go without a reader and
   * without a byte before it is failed with `408` and forgotten — a
   * download nobody asked for is not kept for the life of the connection.
   * Swept on a timer of that period, so a stream goes between one and two
   * of them. Default 30000; `Infinity` turns it off. The same sweep ends a
   * download whose reader takes nothing of what waits for it while the
   * server is held back, and — after two whole periods of silence — an
   * upload the server holds back, both with `408`.
   */
  streamIdleTimeout?: number;
  /**
   * Milliseconds an upload may stand at ONE limit of the server's before
   * this client stops it with `408` — a server that keeps repeating a limit
   * and never moves it. Looked at on the sweeps of `streamIdleTimeout`.
   * Default 300000; `Infinity` turns it off.
   */
  streamHoldTimeout?: number;
  /**
   * Milliseconds the observers of a failure — its `onTimeout` and `onError`
   * hooks, all of them together — may keep whoever called from hearing of
   * it; the call is rejected then, and the hook works on. Default 1000; 0
   * waits for none, `Infinity` for as long as they take.
   */
  observerTimeout?: number;
  /**
   * Streams the server may have open on this client at once — announced and
   * not yet ended. Past it an announcement is refused: answered `429` on the
   * stream's id when the server asked to hear, dropped otherwise. Default
   * 256, the server's own default for the other direction.
   */
  maxStreams?: number;
  /**
   * Streams this client may have open towards its server at once — the ones
   * `createStream()` and `createBlobUploader()` open, until each is ended,
   * terminated or refused. Past it they throw a `WrpcError` of `429`, where
   * a server would have answered the announcement the same. Default 256;
   * `Infinity` lifts it.
   */
  maxOutboundStreams?: number;
  /**
   * Bytes this client may be holding in streams whose reader has not taken
   * them — streams nobody reads yet, and, because nothing here can hold a
   * server back, what a reader that is behind is behind by, past its mark
   * of 32 chunks or two megabytes. The stream that goes past it fails with
   * `413`: its reader is thrown the error, and a server that asked is told
   * and stops. A chunk counts as its bytes plus 256. It is also what the
   * window a download is held to is a share of: half of it, among the
   * streams open, less what the others were told — a server that waits on
   * `write()`'s answer never gets as far as the `413`. Default 64 MiB;
   * `Infinity` lifts it.
   */
  maxStreamBuffer?: number;
  /**
   * Cap (ms) on the transport handshake; default 30000, `0`/`false`
   * disables. Connection setup is the one phase with no liveness signal at
   * all — the heartbeat starts after 'open', and nothing schedules the next
   * reconnect attempt while open() is pending — so a handshake that neither
   * opens nor errors would park the reconnect ladder forever. On expiry the
   * open rejects with a coded 408 `WrpcError` ('Connect timeout') and the
   * normal reconnect cycle continues with the attempt counter intact.
   */
  connectTimeout?: number | false;
  /** Coalesce calls into batch frames; `true` takes the defaults. */
  batch?: BatchOptions | boolean;
  /** Opt-in retry policy of calls and subscriptions; `true` takes the defaults. */
  retry?: RetryOptions | boolean;
  /**
   * Which registered transport to use. Defaults to the URL scheme; 'sse'
   * exists once '@alexify/wrpc/sse' has been required.
   */
  /**
   * A single registered transport name, or an ORDERED fallback list: each
   * candidate gets its own reconnect budget; when one exhausts, the next
   * takes over ('transport-fallback' fires) and only the last exhausting
   * emits 'reconnect-failed'. No default order — the list is yours.
   */
  transport?: string | ClientTransportClass | Array<string | ClientTransportClass>;
  reconnect?: ReconnectOptions | false;
  /**
   * Presents this connection's credential. Awaited inside `open()` on the
   * first connect — so `await connect(url, { authenticate })` returns an
   * already-authenticated client — and again on every reconnect BEFORE the
   * subscriptions are re-opened and the units re-loaded, which is the window
   * an `'open'` listener cannot reach. A throw fails the connection: the
   * transport is terminated, `'authenticate-failed'` fires, and the normal
   * backoff takes over (a first-connect throw rejects `connect()` instead).
   * Call `client.close()` before throwing to stop instead of retrying.
   * Inside the hook, address methods with `client.call('unit/name', args)` —
   * `api` is built by `load()`, which runs after auth.
   */
  authenticate?: (client: WrpcClient<any>, info: { reconnected: boolean; attempts: number }) => unknown;
  /**
   * The per-packet credential: what it answers rides every call, subscribe
   * and event packet as `auth`, for a server whose `auth` gate checks it on
   * every call (it wins over the connection's session for that call). Read
   * on every open — after `authenticate` — and after every refresh, held to
   * `connectTimeout`; `null` or `''` sends none. Not on the REST leg, whose
   * requests present the connection's `headers` each time. A server older
   * than 4.0 ignores the field — and its hooks see it.
   */
  credential?: (client: WrpcClient<any>) => string | null | undefined | Promise<string | null | undefined>;
  /**
   * Single-flight credential refresh for a LIVE connection (`authenticate`
   * heals a NEW one). When a call is refused with a listed code (default
   * `[401]`), the handler runs once for ALL concurrent refusals and each
   * refused call is re-issued exactly once, with a fresh packet id, on both
   * the packet and the REST leg. If the refresh itself fails — or the retry
   * is refused again — the ORIGINAL error surfaces. Never fires for calls
   * made inside the `authenticate` hook. Note: wrpc's own "no session"
   * refusal is 403 on a server without `auth`; list it via `on` to cover it.
   * A 403 with `details.reason: 'forbidden'` (a right the caller lacks) is
   * never refreshed, and a 401 `revoked` signs out instead.
   *
   * A refresh that fails is told apart: a code of `fatal` (default
   * `[401, 403]`) — or an error with `signOut: true` — is a refused
   * credential, and signs the user out; anything else (408, 429, 5xx, a
   * closed socket, an error without a code) is the server's moment, tried
   * again `retry.attempts` times a growing wait apart while the connection
   * is up, then rested by a breaker for `cooldown` ms (0: no breaker), after
   * which one attempt goes through; `onExhausted: 'signOut'` signs out
   * instead of waiting. A refused caller waits no longer than its own
   * deadline (`timeout`, `callTimeout`), and then gets its refusal back with
   * `details.refresh: 'pending'`.
   */
  refresh?: RefreshHook | RefreshOptions;
  /**
   * What a sign-out does — a refused credential, a revoked session:
   * `'anonymous'` (default) keeps the connection for public methods and
   * refreshes nothing until a sign-in (`reauthenticate()`, a reconnect whose
   * `authenticate` succeeds); `'close'` closes the client.
   */
  signOut?: 'anonymous' | 'close';
  /**
   * Called once per sign-out, and done — for no longer than `callTimeout` —
   * before `'signed-out'` is emitted: where a token store is cleared.
   */
  onSignOut?: (client: WrpcClient<any>, info: SignOutInfo) => unknown;
  /**
   * The advisory rights of a method, by the `authz` introspection carries of
   * it (under the server's `introspection: { authz: true }`): the functions
   * of a server's policy, at the same stages — `preAuthorize` before the
   * args are checked and `authorize` behind it, with the args that leave —
   * and with the same arguments. Anything but `true` refuses locally — a 403
   * with `details: { reason: 'forbidden', local: true }`, nothing on the
   * wire — but for `undefined`: this end does not know, and the server,
   * which asks its own in any case, says. The principal is what the
   * `principal` option says, null without one.
   */
  preAuthorize?: (
    context: ClientHookContext,
    principal: any,
    authz: any,
    extra: HookExtra,
  ) => boolean | undefined | Promise<boolean | undefined>;
  /** See `preAuthorize`. */
  authorize?: (
    context: ClientHookContext,
    principal: any,
    authz: any,
    args: any,
    extra: HookExtra,
  ) => boolean | undefined | Promise<boolean | undefined>;
  /**
   * Who the user is, for the rights above and for `context.principal` of
   * every hook: a value, or a function asked for every attempt.
   */
  principal?: Principal | null | (() => Principal | null | Promise<Principal | null>);
  /**
   * Connection-phase headers, re-evaluated on every open (function form
   * included) so a reconnect presents fresh values. They ride as REAL
   * request headers on http/sse and on ws from Node; on ws from a browser —
   * whose WebSocket constructor takes no headers — as a `wrpc.h.<base64url>`
   * subprotocol offer, the one handshake header a page controls (see
   * `carrier`); and in the `wrpc:connect` message on the worker transport.
   * The server surfaces them on `client.meta.headers` /
   * `context.meta.headers`, observed headers winning, and drops the names a
   * page could forge from a declared bag (cookie, host, origin, forwarded,
   * via, x-real-ip, sec-*, content-*, proxy-*, x-wrpc-*, x-forwarded-*).
   * A `Bearer` authorization rides as `wrpc.bearer.<token>`.
   *
   * Keys are normalized to kebab-case (`xAppVersion` -> `x-app-version`), so
   * one spelling addresses a value whatever carrier brought it — and that is
   * the spelling to write in `schema.headers`. Values are stringified, so a
   * number arrives as a string on every transport rather than being coerced
   * on http and dropped on ws.
   */
  headers?: Record<string, unknown> | (() => Record<string, unknown> | Promise<Record<string, unknown>>);
  /**
   * Connection-phase metadata — headers' unvalidated sibling. Re-evaluated
   * on every open; rides the `x-wrpc-meta` request header on http/sse and
   * on ws from Node, a `wrpc.m.<base64url>` subprotocol offer on ws from a
   * browser (see `carrier`), and the `wrpc:connect` message on the worker
   * transport. Lands on `client.meta.data` server-side. Never
   * runs through schema validation — see the per-call twin in CallOptions.
   *
   * Keys are kebab-normalized like `headers`; values keep their JSON types
   * unless `metaFormat` is `'prefixed'`.
   */
  meta?: Record<string, unknown> | (() => Record<string, unknown> | Promise<Record<string, unknown>>);
  /**
   * How the connection-phase `meta` bag is spelled on the wire.
   *
   * `'json'` (default) sends one `x-wrpc-meta` header of percent-encoded
   * JSON: type-faithful, and one stable name on the CORS allowlist.
   *
   * `'prefixed'` sends one `x-wrpc-meta-<key>` header per entry — the S3
   * `x-amz-meta-*` idiom, so a gateway can route on, inject or strip an
   * individual key without JSON surgery. Values become strings (objects are
   * JSON-stringified, null/undefined drop the key), and cross-origin
   * callers must name each key in `cors.metaHeaders`.
   *
   * The choice changes the wire wherever real headers travel — http, sse,
   * ws from Node; a browser ws token and the worker message stay one JSON
   * bag. What it changes everywhere is the VALUES: `'prefixed'` flattens on every
   * transport, so the bag the server observes never depends on the carrier.
   */
  metaFormat?: 'json' | 'prefixed';
  /**
   * How the declared `headers`/`meta` leave on the **ws** handshake.
   *
   * `'auto'` (default): real request headers where the platform's WebSocket
   * can set them (Node), subprotocol carrier tokens where it cannot (a
   * browser: `Sec-WebSocket-Protocol: wrpc.v2, wrpc.v1, wrpc.h.<b64u>,
   * wrpc.m.<b64u>`). A server that answers `wrpc.v1` to that may be a 1.0
   * server, which reads no token: the client then dials once more with the
   * query, and keeps it for that connection's reconnects.
   * Either way the connect URL — which lands in access logs — stays clean.
   *
   * `'protocol'` forces the tokens. `'query'` sends the `wrpc_h` /
   * `wrpc_meta` connect-URL parameters instead — for an intermediary that
   * mangles `Sec-WebSocket-Protocol`. An empty `protocols` offer means the
   * query too (a token needs a protocol the server can answer next to it),
   * so `'protocol'` with `protocols: []` is a TypeError.
   *
   * The two tokens share ONE 2048-byte budget, headers first; an oversize
   * bag is dropped with a `meta.oversize` warning, never the connection.
   */
  carrier?: 'auto' | 'protocol' | 'query';
  /**
   * Pluggable query-string serializer (qs and friends) for mapped REST
   * requests over the http transport — mirror of the server's option.
   */
  querystring?: { stringify(query: object): string };
  /**
   * Fetch implementation for the http/sse transports; defaults to the
   * runtime's own global `fetch`. Lets a Node server inject undici's
   * `fetch` bound to a tuned `Agent`/`Pool` (keep-alive, proxying, a
   * caching interceptor) for server-to-server wrpc traffic, without wrpc
   * ever depending on undici. Re-resolved on every open, like `headers`.
   */
  fetch?: typeof globalThis.fetch;
  /**
   * Client-side pre-validation: fastify's `validatorCompiler`, `({ schema,
   * httpPart }) => validate`, or anything with compile(schema) — ajv —
   * applied to the introspected input schema parts, so a doomed call rejects
   * locally (WrpcError 400 + details) without the round trip. A client's
   * validator answers synchronously: one that answers a promise refuses
   * every value and says so (the server, which checks whatever a client
   * sends, waits for its own). Named `validation: { ajv }` before 4.0,
   * which is now a ConfigError.
   */
  validatorCompiler?:
    | ((input: {
        schema: object;
        httpPart: 'params' | 'querystring' | 'body' | 'response';
      }) => (value: unknown) => unknown)
    | { compile(schema: object): (value: unknown) => unknown };
  /**
   * fastify's `serializerCompiler`, `({ schema }) => serialize`, or anything
   * with compile(schema): writes an ask's answer by its `emits` entry's
   * `schema.returns` (carried by introspection) — the fields the schema does
   * not name are not sent.
   */
  serializerCompiler?:
    | ((input: { schema: object }) => (value: unknown) => string)
    | { compile(schema: object): (value: unknown) => string };
  /**
   * Which checks this client runs with its `validatorCompiler`: `input` (on)
   * — a call against the introspected input schemas, before it is sent;
   * `output` (off) — an ask's answer against `schema.returns`, a 500 to the
   * server for one that does not hold. `validation: { ajv }` before 4.0 is a
   * ConfigError.
   */
  validation?: { input?: boolean; output?: boolean };
  /**
   * The client half of the server's wire codec — same structural shape.
   * The packet half (single-line text) frames ws/http/sse packet paths;
   * the optional `rest` section frames REST-leg BODIES (values, not
   * packets — binary allowed). Either half alone is valid.
   */
  /**
   * Binary attachments: bytes in args and results travel as bytes in one
   * frame and arrive as Uint8Arrays — on a connection that negotiated
   * protocol revision 2 (see `revision`); a 1.0 server is sent JSON. On by
   * default; `false` makes this client speak revision 1 to every server
   * (it offers `wrpc.v1` alone); off under a packet `codec`.
   */
  attachments?: boolean;
  codec?:
    | WrpcNegotiatedCodec
    | {
        encode(packet: unknown): string;
        decode(text: string): unknown;
        contentType?: string;
        rest?: {
          encode(value: unknown): string | Uint8Array;
          decode(body: Uint8Array | string): unknown;
          contentType?: string;
        };
      }
    | {
        rest: {
          encode(value: unknown): string | Uint8Array;
          decode(body: Uint8Array | string): unknown;
          contentType?: string;
        };
      };
  /** Shorthand for `reconnect.minDelay`. */
  reconnectTimeout?: number;
  heartbeat?: HeartbeatOptions | false;
  /**
   * Selects the `event` transport: the connection lives in the worker, the
   * page talks to it over a private `MessagePort`. A `ServiceWorker`
   * (`navigator.serviceWorker.controller`), a `SharedWorker` (reached
   * through its `port`), a dedicated `Worker`, or a raw `MessagePort` — the
   * worker side runs a `WrpcClientProxy`.
   *
   * Or a function that answers one, asked on **every** open — the first, and
   * each reconnect: the worker of the last open may be gone. One that
   * answers nothing (`null`, `undefined`) fails that open with a
   * `ClosedError`, and the reconnect cycle asks again; a first `connect()`
   * rejects with it, so wait for the worker there
   * (`async () => (await navigator.serviceWorker.ready).active`). It is held
   * to `connectTimeout`.
   *
   * A `ServiceWorker` that is replaced under the page is followed without a
   * function: the port closes as soon as it turns `redundant`, and the next
   * open dials `navigator.serviceWorker.controller` — the worker that took
   * over — once the page has one.
   */
  worker?: WorkerSource;
  /** The RtcLink a `transport: 'webrtc'` client speaks over (`@alexify/wrpc/webrtc`). */
  link?: import('./webrtc/browser.js').RtcLink;
  /**
   * Instead of a link: a data channel the application negotiated itself,
   * or a factory asked for one on every (re)open (`@alexify/wrpc/webrtc`).
   */
  channel?: import('./webrtc/browser.js').ChannelSource;
  /** With `channel`: the message size to fragment at (default 16 KiB). */
  maxMessageSize?: number;
  /**
   * Options of the `ws` transport: the marks its writers are paced by
   * (`highWaterMark` 1 MiB, `lowWaterMark` 256 KiB, `maxHighWaterMark`
   * 16 MiB). A `WrpcClientProxy` hands them to the socket it owns.
   */
  ws?: WsTransportOptions;
  /**
   * @experimental Options of the `wt` transport (WebTransport over HTTP/3):
   * the `WebTransportOptions` handed to the constructor, plus the
   * implementation to construct with where `globalThis.WebTransport` is not
   * one — a Node client over an injected implementation, a fake in tests.
   * Without either, open() throws and a fallback list moves on.
   */
  wt?: WtTransportOptions;
  /**
   * @experimental Per-message compression of what this client sends —
   * WebTransport, WebRTC over `channel` or `link`, the broker binding, and
   * the WebSocket from Node (where the built-in WebSocket only inflates;
   * negotiated over the first ping/pong, a no-op in a browser). Off by
   * default; on only once the peer named the same codec (a raw WebRTC
   * channel has no handshake: both applications turn it on).
   */
  compression?: boolean | CompressionOptions;
  /**
   * @experimental Session encryption, from `createEncryption()` of
   * `@alexify/wrpc/encryption`: a Noise handshake inside `open()`, then
   * every frame sealed. A client that has one never speaks plaintext — a
   * transport that cannot carry it (checked up front, the fallback list
   * included) is a TypeError, a server that does not answer is a failed
   * connection. With `worker`, it belongs to the `WrpcClientProxy` instead.
   * The `broker` transport takes the KEYRING form instead — `{ keys, … }`,
   * shared with the service (`EnvelopeEncryptionOptions`).
   */
  encryption?: Encryption | { keys: unknown; [option: string]: unknown } | null;
  /**
   * @experimental The `broker` transport (`@alexify/wrpc/broker`, Node): a
   * broker with the `direct` capability, or the capability itself. Typed
   * structurally here so this browser-safe file never references the Node
   * subpath; `Broker` in `@alexify/wrpc/broker` is the precise type.
   */
  broker?: { direct?: object; inbox?: () => string } | object;
  /**
   * @experimental The `worker` transport (`@alexify/wrpc/worker`, Node): the
   * groups of threads the `worker://<group>` of the url is one of —
   * `createWorkers()`, or `host.workers` inside a thread. Not to be mistaken
   * for `worker`, a browser's. Typed structurally here, as `broker` is.
   */
  workers?: { pool(name: string): object } | object;
  /**
   * With `transport: 'worker'` and `mode: 'session'`: who this client is to
   * the thread, vouched for by the caller — the state of its session.
   */
  session?: Record<string, unknown>;
  /**
   * With `transport: 'broker'` or `'worker'`: request/response or a
   * full-protocol session. A broker's default is `'stateless'`, a thread's
   * `'session'`.
   */
  mode?: 'stateless' | 'session';
  /** With `transport: 'broker'`: the service address; default `wrpc.<host of broker://host>`. */
  address?: string;
  /**
   * With `transport: 'broker'`: how long the broker may hold a request nobody
   * took (ms). With `transport: 'worker'` and `mode: 'stateless'`: how long
   * one request may take; default 30 000.
   */
  requestTimeout?: number;
  /**
   * @experimental With `transport: 'broker'`: the largest inflated frame
   * accepted (default 16 MiB). With `transport: 'sse'`: the characters one
   * event of the stream may hold while it is put together (default 16 MiB)
   * — past it the stream is an error and the connection reconnects.
   */
  maxMessage?: number;
  /**
   * Off by default, unlike the server: a client that printed on every
   * reconnect would be noise in a browser console nobody asked for. A logger
   * observes errors in addition to the `'error'` event, it does not replace
   * it.
   */
  logger?: WrpcLogger | boolean;
  /**
   * Off unless a tracer, a meter, or the OTel api module is supplied. With a
   * propagator, outgoing packets carry `tp`/`ts` so the server's span becomes
   * a child of this client's.
   */
  telemetry?: WrpcTelemetryOptions | null;
  /** Jitter source; injectable so tests can pin the backoff schedule. */
  random?: () => number;
  /**
   * Packet, subscription and stream ids; uuid v4 unless the app brings its
   * own (cuid/ulid/a test counter). Correlation ids, not secrets. A stream
   * id must stay within 255 UTF-8 bytes (the chunk header stores its
   * length in one byte).
   */
  generateId?: () => string;
  /**
   * WebSocket subprotocols to offer. Defaults to ['wrpc.v2', 'wrpc.v1'] —
   * the revisions this client speaks, newest first (['wrpc.v1'] alone under
   * `attachments: false` or a packet codec) — of which the server selects
   * one: a 1.0 server selects 'wrpc.v1' and is then spoken to as 1.0 was
   * (see `revision`). An empty array offers nothing (the pre-versioning
   * handshake, revision 1) — and with nothing offered a browser's declared
   * bags fall back to the connect-URL query, see `carrier`.
   * See protocol.md#versioning.
   */
  protocols?: Array<string>;
  proxy?: (data: string, packet: object | null) => void;
}

export interface WrpcClientProxyOptions extends WrpcClientOptions {
  /**
   * The server the worker connects to. Defaults to `self.location`'s origin
   * with the matching `ws:`/`wss:` scheme — right for a Service Worker on
   * the site it serves; a SharedWorker proxying to another origin names it.
   */
  url?: string;
}

export class WrpcClientProxy extends Emitter {
  constructor(options?: WrpcClientProxyOptions);
  open(): Promise<void>;
  close(): void;
}

/**
 * Push -> pull adapter: the bridge between "something calls me with a
 * value" and "someone is `for await`-ing values". The queue is bounded —
 * a producer that outruns the consumer drops the OLDEST value and says so
 * through `dropped`.
 */
export declare class EventStream<T = unknown> implements AsyncIterableIterator<T> {
  constructor(options?: { signal?: AbortSignal; highWaterMark?: number });
  readonly length: number;
  readonly closed: boolean;
  dropped: number;
  push(value: T): boolean;
  end(): void;
  fail(error: Error): void;
  next(): Promise<IteratorResult<T>>;
  return(): Promise<IteratorResult<T>>;
  [Symbol.asyncIterator](): AsyncIterableIterator<T>;
}

export declare function createEventStream<T = unknown>(options?: {
  signal?: AbortSignal;
  highWaterMark?: number;
}): EventStream<T>;

/** The third argument every subscription handler receives. */

/**
 * A logger to inject. Every member is optional so that both shapes are
 * structurally assignable without importing anybody's types:
 *
 * - a **structured** logger (pino, bunyan, winston) — identified by `child`
 *   or `level`, and called as `(entry, message)`
 * - a **Console** — called as `(message)`, with the entry dropped
 *
 * `true` logs to the global console; `false` disables logging outright. An
 * object that matches neither shape disables it too: an observability option
 * never throws.
 */
export interface WrpcLogger {
  child?(bindings: Record<string, unknown>): WrpcLogger;
  level?: unknown;
  log?(...args: any[]): void;
  info?(...args: any[]): void;
  debug?(...args: any[]): void;
  warn?(...args: any[]): void;
  error?(...args: any[]): void;
}

/**
 * The normalized writer wrpc hands BACK (context.log, client.log): every
 * level exists, `child` always answers, and `enabled` is false when logging
 * is off. What a user injects is {@link WrpcLogger}; this is what they get.
 */
export interface WrpcLogWriter {
  readonly enabled: boolean;
  child(bindings: Record<string, unknown>): WrpcLogWriter;
  log(entry: Record<string, unknown>, message?: string): void;
  info(entry: Record<string, unknown>, message?: string): void;
  debug(entry: Record<string, unknown>, message?: string): void;
  warn(entry: Record<string, unknown>, message?: string): void;
  error(entry: Record<string, unknown>, message?: string): void;
}

// ---------------------------------------------------------------------------
// OpenTelemetry
//
// Structural views of the OTel objects, so a real SDK is assignable without
// wrpc importing (or depending on) @opentelemetry/api. Only `Span.end` is
// required — everything a span might not implement is optional, and wrpc
// calls it optionally.

export interface WrpcSpan {
  setAttribute?(key: string, value: unknown): unknown;
  // The optional parameters are `unknown`, not a narrower guess. A real
  // OTel `Span.addEvent` takes `Attributes | TimeInput` there and a real
  // `setStatus` takes a `SpanStatus`, and a structural view that describes
  // them more narrowly than they are does not merely lose precision — it
  // makes the genuine article UNASSIGNABLE, which is the one thing this
  // view exists to allow. wrpc only ever calls these, never implements
  // them, so nothing here needs the narrower shape.
  addEvent?(name: string, attributes?: unknown, startTime?: unknown): unknown;
  recordException?(error: unknown, time?: unknown): void;
  setStatus?(status: unknown): unknown;
  end(endTime?: unknown): void;
}

export interface WrpcTracer {
  startSpan?(name: string, options?: unknown): WrpcSpan;
  /**
   * A UNION of the two shapes, because wrpc calls both and a tracer
   * implements one: with a parent context when the implementation declares
   * four parameters, without one otherwise (a 3-argument implementation
   * handed four arguments never runs its callback at all, so the arity is
   * checked, not assumed). Declaring only the 3-argument form let a
   * hand-written parented tracer type-check and then break at runtime; an
   * overload pair would have demanded both shapes from one implementation,
   * which no real tracer provides.
   */
  startActiveSpan?:
    | (<T>(name: string, options: unknown, fn: (span: WrpcSpan) => T) => T)
    | (<T>(name: string, options: unknown, parent: unknown, fn: (span: WrpcSpan) => T) => T);
}

export interface WrpcCounter {
  add(value: number, attributes?: Record<string, unknown>): void;
}

export interface WrpcHistogram {
  record(value: number, attributes?: Record<string, unknown>): void;
}

export interface WrpcMeter {
  createCounter(name: string, options?: unknown): WrpcCounter;
  createHistogram(name: string, options?: unknown): WrpcHistogram;
  createUpDownCounter?(name: string, options?: unknown): WrpcCounter;
}

export interface WrpcPropagation {
  inject(context: unknown, carrier: object, setter: unknown): void;
  extract(context: unknown, carrier: object, getter: unknown): unknown;
}

export interface WrpcContextApi {
  active(): unknown;
}

export interface WrpcTelemetryApi {
  trace?: { getTracer(name: string, version?: string): WrpcTracer };
  metrics?: { getMeter(name: string, version?: string): WrpcMeter };
  propagation?: WrpcPropagation;
  context?: WrpcContextApi;
}

/**
 * Two injection modes. `{ api }` — the `@opentelemetry/api` module, from
 * which wrpc derives its own tracer and meter so spans carry the
 * `@alexify/wrpc` instrumentation scope. `{ tracer, meter }` — pre-built
 * instances; either alone is a supported configuration.
 *
 * With neither, telemetry is off and every recording path is a no-op.
 *
 * @experimental The telemetry writer shapes and metric set may change in a
 * minor release; see CONTRIBUTING.md "Stability and deprecation".
 */
export interface WrpcTelemetryOptions {
  api?: WrpcTelemetryApi;
  tracer?: WrpcTracer;
  meter?: WrpcMeter;
  /**
   * Default true. When false, the peer address is left off spans. A session
   * token is never recorded at any setting — that is a credential, not an
   * identity, and the two do not share a switch.
   */
  includeIdentity?: boolean;
  /**
   * Trace context is written to, and read from, the packet's `tp`/`ts`
   * fields through these. `api` supplies both; pass them explicitly when
   * injecting a bare `tracer`/`meter`. Without a propagator wrpc emits local
   * spans only — it will not hand-roll the W3C format.
   */
  propagation?: WrpcPropagation;
  context?: WrpcContextApi;
  /**
   * Default true, as in gRPC and HTTP instrumentation: an inbound
   * `traceparent` becomes the server span's parent. Set false when peers are
   * untrusted — a hostile client can otherwise forge trace ids.
   */
  trustRemoteContext?: boolean;
}

export interface CallPacket {
  type: 'call';
  id: string;
  method: string;
  args: object;
}

export interface StreamPacket {
  type: 'stream';
  id: string;
  name?: string;
  size?: number;
  status?: 'end' | 'terminate';
}

/**
 * Fire-and-forget, both directions; `name` is 'unit/event'. With an `id`
 * it is an ask (server → client): the receiver MUST answer with a
 * `callback` carrying the same id.
 */
export interface EventPacket {
  type: 'event';
  name: string;
  data?: unknown;
  id?: string;
}

export interface SubscribePacket {
  type: 'subscribe';
  id: string;
  method: string;
  args?: object;
  lastEventId?: string;
}

/** One value of a subscription; `eventId` only for tracked values. */
export interface DataPacket {
  type: 'data';
  id: string;
  eventId?: string;
  data?: unknown;
}

/** A subscription's terminal packet — refusals included. */
export interface EndPacket {
  type: 'end';
  id: string;
  error?: { message: string; code: number; details?: unknown };
}

export interface UnsubscribePacket {
  type: 'unsubscribe';
  id: string;
}

export interface CancelPacket {
  type: 'cancel';
  id: string;
}

/** A JSON array of packets: several requests, or several answers, in one frame. */
export type BatchFrame = Array<
  CallPacket | SubscribePacket | UnsubscribePacket | CancelPacket | StreamPacket | EventPacket
>;

/** App-level heartbeat; see HeartbeatOptions. */
export interface HeartbeatPacket {
  type: 'ping' | 'pong';
}

export function chunkEncode(id: string, payload: Uint8Array): Uint8Array;
export function chunkDecode(chunk: Uint8Array): {
  id: string;
  payload: Uint8Array;
};
