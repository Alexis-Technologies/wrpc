// The engine-agnostic server core — routers and procedures, subscriptions,
// sessions, rooms, the per-connection Client and per-call Context — as
// types. Everything here is node-free: it is what index.d.ts (the Node
// surface) and webrtc/browser.d.ts (a browser peer serving a router over a
// data channel) share, exactly as client.d.ts is shared by the two halves of
// the client. It has no runtime file of its own: the names below ship through
// the main barrel and, for a browser peer, through @alexify/wrpc/webrtc.
import type { EncryptionInfo } from './encryption/browser.js';
import {
  Emitter,
  WrpcError,
  WrpcReadable,
  WrpcWritable,
  WrpcLogWriter,
  WrpcLogger,
  WrpcCodec,
  WrpcConnectionCodec,
  StreamLedger,
  DefinedHooks,
} from './client.js';

// ---------------------------------------------------------------------------
// Router / procedures

export type EventName = PropertyKey;

/** Per-message send options on the server side: `Client.sendEvent`, `Client.sendRaw` and the broadcast `emit`. */
export interface ServerSendOptions {
  /** A datagram where the transport has them (WebTransport): lossy, unordered; reliable elsewhere. */
  unreliable?: boolean;
  /** Send uncompressed even when permessage-deflate was negotiated and the size clears the threshold. */
  compress?: boolean;
}

export type BroadcastEmitOptions = ServerSendOptions;

/**
 * One message shared by every recipient of a broadcast: the serialized
 * packet plus an engine-owned cache slot. An engine claims `frames` when it
 * is null and reuses it when it already holds that engine's own cache; a
 * slot claimed by a different engine (a mixed room) means "use `text`".
 * Application code never builds one — `Broadcast.emit` does.
 */
export interface SharedMessage {
  text: string;
  frames: unknown | null;
  compress: boolean;
}

export interface State {
  [key: string]: unknown;
}

/**
 * A validator is a plain `(value) => value | throws` function (returning
 * undefined keeps the original value) or a Standard Schema object.
 */
export type Validator<T = unknown> =
  | ((value: T) => T | undefined | Promise<T | undefined>)
  | { '~standard': { validate(value: unknown): unknown } };

/**
 * One handler signature for both kinds, so a bare function still gets its
 * parameters contextually typed. A call ignores the third argument; a
 * subscription (an async generator) reads `lastEventId` and `signal` from it.
 */
export type ProcedureHandler = (
  context: Context,
  args: any,
  subscription: SubscriptionOptions,
) => unknown | Promise<unknown> | AsyncIterable<unknown>;

/** A handler that answers with a stream of values. */
export type SubscriptionHandler = ProcedureHandler;

/**
 * Where a procedure's queue stands: before `preValidation` whoever waits
 * holds nothing, valid or not; before `authorize` only valid calls wait, and
 * the queue bounds what that function asks as well; before `preHandler` (the
 * default) only valid calls with the right to run, still holding nothing; before `handler` a waiting call holds
 * whatever its preHandler hooks took — a transaction, a connection.
 */
export type QueuePlace = 'preValidation' | 'authorize' | 'preHandler' | 'handler';

export interface QueueOptions {
  concurrency: number;
  size?: number;
  timeout?: number;
  /** Where the call waits for its slot; `queueBefore` of the router or the host where it is not said. */
  before?: QueuePlace;
}

/**
 * How the events of one connection wait for the hooks of the ones before
 * them, in one direction: `'all'` (the default) one queue, `'event'` one per
 * event name, `'none'` nobody waits, or a function that answers the queue's
 * key — null for none. An event waits for the one before it to start, never
 * for its handler to end, and only where hooks run at all.
 */
export type EventOrderMode = 'all' | 'event' | 'none' | ((name: string) => string | null);

/**
 * The bounds of what waits on a connection: `limit` events (1024) that came
 * in `bytes` of messages (16 MiB; what a client SENDS is counted by `limit`
 * alone), and which one goes past either — `'new'` (default) or `'old'`.
 */
export interface EventOrderLimits {
  limit?: number;
  bytes?: number;
  drop?: 'new' | 'old';
}

/** A host's `eventOrder`: its inbound events. What a server sends passes no hooks. */
export type InboundEventOrder = EventOrderMode | ({ in?: EventOrderMode } & EventOrderLimits);

/**
 * One node of a {@link Signature}: a type name (`'string'`, `'number[]'`,
 * `'string|null'`), a field map whose keys may end in `?`, or a one-element
 * array meaning "an array of that". Deliberately closed — it crosses the wire
 * and ends up in a file someone compiles, so `wrpc types` renders anything it
 * does not recognise as `unknown`. See docs/reference/protocol.md.
 */
export type SignatureShape = string | [SignatureShape] | { [field: string]: SignatureShape };

/**
 * What a procedure looks like, for codegen. Not validation — `input`/`output`
 * are what enforce anything.
 */
export interface Signature {
  args?: SignatureShape;
  /** A call's result. Ignored on a subscription, which yields `data`. */
  returns?: SignatureShape;
  /** A subscription's value. Ignored on a call, which answers `returns`. */
  data?: SignatureShape;
}

// ---------------------------------------------------------------------------
// Subscriptions

/** A value labelled with the id a resuming client will send back. */
export interface Tracked<T = unknown> {
  id: string;
  data: T;
}

/** Labels one yielded value so a reconnect can resume after it. */
export declare function tracked<T>(eventId: string | number, data: T): Tracked<T>;

export declare function isTracked(value: unknown): value is Tracked<unknown>;

/**
 * A bounded replay buffer. `since()` answers with what a client missed —
 * or `null` when the id has fallen out of the buffer, so a caller can
 * choose between a snapshot and an error instead of silently skipping a gap.
 */
export declare class EventLog<T = unknown> {
  /** Which log incarnation mints this log's ids (the `<epoch>.` prefix). */
  readonly epoch: string;
  constructor(options?: { size?: number; start?: number });
  readonly size: number;
  readonly length: number;
  readonly lastEventId: string | null;
  push(data: T): string;
  since(lastEventId?: string | null): Array<Tracked<T>> | null;
  clear(): void;
}

/**
 * Ids are `<epoch>.<n>`: random epoch per instance by default, so a
 * lastEventId from another process (or a restart) is a foreign epoch and
 * since() answers null — an honest "cannot resume" — instead of a numeric
 * coincidence. A persisted/shared log passes its own stable `epoch`.
 */
export declare function createEventLog<T = unknown>(options?: {
  size?: number;
  start?: number;
  epoch?: string;
}): EventLog<T>;

export interface SubscriptionOptions {
  /** What the client says it last saw; undefined on a fresh subscribe. */
  lastEventId?: string;
  /** Aborted on unsubscribe or disconnect. Honour it, or the feed leaks. */
  signal: AbortSignal;
}

/**
 * The packet an invocation came with, the same on every carrier: frozen, and
 * without its payload — that is `extra.args`.
 */
export interface RequestHead {
  readonly type: 'call' | 'subscribe' | 'event';
  /** The caller's correlation id; null for an event, which is not answered. */
  readonly id: string | number | null;
  /** The wire target: `'unit/name'`, `'unit.vN/name'`. */
  readonly method: string;
  /** The caller's per-invocation metadata — `context.callMeta`. */
  readonly meta: Readonly<Record<string, unknown>>;
  /** On a subscribe: what a resuming client says it last saw. */
  readonly lastEventId?: string | null;
}

/**
 * Which answer this is: a call's `callback`, one value of a feed (`data`),
 * the `end` of a feed, or the end of an `event`, which is not sent. `error`
 * where it is one, by its code.
 */
export interface AnswerHead {
  readonly type: 'callback' | 'data' | 'end' | 'event';
  readonly id: string | number | null;
  readonly eventId?: string;
  readonly error?: { readonly code: number };
}

/** The form a payload travels in. */
export type PayloadFormat = 'json' | 'typed' | 'frame' | 'codec' | 'parsed' | 'raw';

/**
 * The last argument of every phase: what depends on the carrier, or on the
 * stage the invocation is at. Read-only.
 */
export interface HookExtra {
  /** The transport's kind: `'ws'`, `'http'`, `'sse'`, `'event'` (a worker's port), `'wt'`, `'webrtc'`, `'broker'`. */
  readonly transport: string;
  /** `'rest'` for a call that came as an endpoint's request, `'packet'` for every other. */
  readonly via: 'packet' | 'rest';
  /**
   * What the payload being read or written is made of: `'json'`, `'typed'`
   * (the wire of its schema), `'frame'` (attachments: it holds bytes),
   * `'codec'` (the application's), `'parsed'` (a host's own parser read it),
   * `'raw'` (an endpoint's answer that is no JSON: text under a type of its
   * own, a file — and no payload at all where it is a stream).
   */
  readonly format: PayloadFormat;
  /** Which part of the message that is. */
  readonly part: 'args' | 'body' | 'data' | 'result' | 'error';
  /**
   * The args. Read before the Parsing stage — in `onRequest`,
   * `onSubscribe` — they are parsed there and then, as they arrived, and
   * reading ones that do not parse throws a WrpcError 400. That is a body
   * parsed for a caller nobody has checked yet: for a rule about the data,
   * prefer `preValidation` or `preHandler`, which only admitted callers reach.
   */
  readonly args: any;
  /**
   * What arrived, in the shape its carrier gives it — the packet, an
   * endpoint's request with its raw body — up to `preHandler`; undefined
   * after. Never a credential.
   */
  readonly source: any;
  /** The result, once it was sent: in `onResponse`. */
  readonly result: unknown;
  /** The whole error of an invocation that failed: from `onError` on. */
  readonly error: any;
}

/**
 * A lifecycle hook: named phases, fastify-style, with no `next`. A hook
 * runs and either returns (the pipeline continues) or throws an error whose
 * numeric `code` becomes the wire code. "After" is a later phase, not code
 * after a next() call. This is the shape of any phase; each has a type of
 * its own below, which `RouterHooks` gives it.
 */
export type Hook = (context: Context, payload: unknown, extra: HookExtra) => unknown | Promise<unknown>;

/** `onRequest` (the session restored, before access) and `onSubscribe` (after it). */
export type RequestHook = (context: Context, head: RequestHead, extra: HookExtra) => unknown | Promise<unknown>;

/**
 * preParsing, after access: the payload as it arrived — its text, its bytes,
 * null where there is none. Returning another replaces it, in the same
 * form; anything else but undefined is a 500.
 */
export type ParsingHook = (
  context: Context,
  raw: string | Uint8Array | null,
  extra: HookExtra,
) => string | Uint8Array | null | undefined | void | Promise<string | Uint8Array | null | undefined | void>;

/** preValidation (the args as parsed) and preHandler (as validated): their fields are the hook's to change. */
export type ArgsHook = (context: Context, args: any, extra: HookExtra) => unknown | Promise<unknown>;

/** preSerialization: a call's result, or one value of a feed. Returning anything but undefined replaces it. */
export type ResultHook = (context: Context, result: any, extra: HookExtra) => unknown | Promise<unknown>;

/**
 * onSend, after the Serialization stage: which answer this is, and the
 * payload that will be written — the JSON text of a result (a serializer's
 * projection where the procedure has one), of a feed's value or of an
 * error (`head.error`), or the attachments frame of an answer that holds
 * bytes. Returning a string or such a frame replaces it. The result is not
 * on the head: it is the payload, already written, so a hook that changed
 * it in place (as 3.x hooks did) throws — a 500 — instead of changing
 * nothing that leaves.
 */
export type SendHook = (
  context: Context,
  head: AnswerHead,
  payload: string | Uint8Array | undefined,
  extra: HookExtra,
) => string | Uint8Array | undefined | void | Promise<string | Uint8Array | undefined | void>;

/** onResponse and onRequestAbort: exactly one of them follows every onRequest. Observational. */
export type ResponseHook = (context: Context, head: AnswerHead, extra: HookExtra) => unknown | Promise<unknown>;

/** onError and onTimeout (a 408, before onError). Observational. */
export type ErrorHook = (context: Context, error: any, extra: HookExtra) => unknown | Promise<unknown>;

/** onUnsubscribe: the feed's terminal packet, whatever ended it. Observational. */
export type UnsubscribeHook = (
  context: Context,
  terminal: Readonly<{
    type: 'end';
    id: string | number;
    error?: { message: string; code: number; details?: unknown };
  }>,
  extra: HookExtra,
) => unknown | Promise<unknown>;

/**
 * Connection lifecycle hook; observational and contained. `onConnect`
 * receives null; `onDisconnect` receives `{ rooms }` — a snapshot of the
 * client's rooms taken before destroy() emptied the registry.
 */
export type ConnectionHook = (client: Client, payload: { rooms: Set<string> } | null) => unknown | Promise<unknown>;

/** The phases of one invocation: what every level may register. */
export interface InvocationHooks {
  /** The session restored, before access. */
  onRequest?: RequestHook | Array<RequestHook>;
  /** After access, before the payload is parsed: the raw payload; returning a value replaces it. */
  preParsing?: ParsingHook | Array<ParsingHook>;
  preValidation?: ArgsHook | Array<ArgsHook>;
  preHandler?: ArgsHook | Array<ArgsHook>;
  preSerialization?: ResultHook | Array<ResultHook>;
  onSend?: SendHook | Array<SendHook>;
  onResponse?: ResponseHook | Array<ResponseHook>;
  /** In the place of onResponse, where the caller cancelled or left. */
  onRequestAbort?: ResponseHook | Array<ResponseHook>;
  onError?: ErrorHook | Array<ErrorHook>;
  onTimeout?: ErrorHook | Array<ErrorHook>;
  onSubscribe?: RequestHook | Array<RequestHook>;
  onUnsubscribe?: UnsubscribeHook | Array<UnsubscribeHook>;
}

/** The phases a host or a router may register. */
export interface RouterHooks extends InvocationHooks {
  /** Host- and router-level only. */
  onConnect?: ConnectionHook | Array<ConnectionHook>;
  /** Host- and router-level only. */
  onDisconnect?: ConnectionHook | Array<ConnectionHook>;
}

/** A phase, or `false`: taken back from every level above — alone, or first in a list of the level's own. */
export type Revocable<T> = T | false | Array<T | false>;

/**
 * The phases of a unit's reserved `hooks` key, and of a procedure's own
 * options: no connection phases, and `false` for a phase that a level above
 * registered and this one does without.
 */
export type UnitHooks = {
  [Phase in keyof InvocationHooks]?: Revocable<Exclude<InvocationHooks[Phase], ReadonlyArray<any> | undefined>>;
};

/** A declarative REST mapping: this procedure IS `method path` under basePath. */
/** How a shared cache may treat a route's successful responses. GET/HEAD only. */
export interface HttpCache {
  /** Seconds. */
  maxAge: number;
  /** `public` in Cache-Control (a CDN may store it); default false → `private`. */
  public?: boolean;
  /** Seconds; adds `stale-while-revalidate`. */
  staleWhileRevalidate?: number;
  /** A weak ETag over the body and 304 on a matching If-None-Match; default true. */
  etag?: boolean;
}

export interface HttpRoute {
  method: 'GET' | 'HEAD' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  /** Relative to the server's basePath; segments are static or `:name`. */
  path: string;
  /** Success status; 204 discards the result body by contract. */
  status?: number;
  /** Static response headers on every answer of this route; transport-owned names are refused. */
  headers?: Record<string, string>;
  /**
   * The cache policy of a successful response. Emitted as declared only
   * for a public procedure on a request that restored no session and set
   * no cookie; anything session-bearing answers `private, no-store`.
   */
  cache?: HttpCache;
}

/**
 * The HTTP response seam a REST handler reaches as `context.http`: the
 * request line and headers, `setHeader()` onto this very response (refused
 * once it is sent, and for transport-owned names) and `status()` for its
 * success status. Null on every non-REST transport and on packet-mode HTTP.
 */
export interface HttpReply {
  readonly method: string;
  readonly url: string;
  readonly headers: Record<string, string | Array<string> | undefined>;
  /** The params of a declared route's path, before the args are parsed; empty for `/unit/method`. */
  readonly params: Record<string, string>;
  /** The parsed query: a name that comes twice is a list. */
  readonly query: Record<string, any>;
  setHeader(name: string, value: string | number): void;
  status(code: number): void;
}

/**
 * The fastify.route.schema shape: the parts wrpc understands plus any
 * passthrough keys (tags, summary, security, ...) forwarded to hosts
 * verbatim. `query` and `querystring` are interchangeable spellings.
 */
export interface ProcedureSchema {
  params?: object;
  querystring?: object;
  /** Alias of `querystring`; setting both to different objects throws. */
  query?: object;
  body?: object;
  headers?: object;
  /** Keyed by status code; `false` removes a default wrpc error entry. */
  response?: Record<string | number, object | false>;
  [passthrough: string]: unknown;
}

/**
 * What a `validatorCompiler` is told — fastify's fields, and the wire
 * target. `method`/`url` are the procedure's HTTP mapping, where it has one.
 */
export interface ValidatorCompilerInput {
  schema: object;
  httpPart: 'params' | 'querystring' | 'body' | 'headers' | 'response';
  /** The status the response schema was declared under (`httpPart: 'response'`). */
  httpStatus?: number;
  method?: string;
  url?: string;
  /** The wire target: 'unit/method', 'unit/on.event', 'unit/consumes.queue'. */
  target: string;
}

/** What a `serializerCompiler` is told. */
export interface SerializerCompilerInput {
  schema: object;
  httpStatus?: number;
  method?: string;
  url?: string;
  /** The wire target, or an outbound event's name ('chat/message'). */
  target: string;
}

/** What a compiled validator says of a value: ajv's boolean, or `{ error }` / `{ value }`. */
export type ValidatorVerdict = boolean | { error?: unknown; value?: unknown };

/**
 * A compiled validator in either of fastify's spellings: ajv's (a boolean,
 * the issues on `.errors`) or the other one (`{ error }` when it fails,
 * `{ value }` with what it made of the value) — now, or as a promise the
 * call waits for. A promise that rejects with ajv's `errors` (a `$async`
 * schema) refuses the value by them; any other rejection is the
 * validator's own failure, answered like a validator that throws.
 */
export type CompiledValidator = ((value: unknown) => ValidatorVerdict | PromiseLike<ValidatorVerdict>) & {
  errors?: Array<{ message?: string; instancePath?: string }> | null;
};

/**
 * fastify's `validatorCompiler`, `({ schema, httpPart }) => validate` — or
 * anything with compile(schema), taken as it is: ajv itself.
 */
export type ValidatorCompiler =
  | ((input: ValidatorCompilerInput) => CompiledValidator)
  | { compile(schema: object): CompiledValidator };

/**
 * fastify's `serializerCompiler`, `({ schema, httpStatus }) => serialize` —
 * or anything with compile(schema): fast-json-stringify behind `{ compile }`.
 * A serializer answers the payload's JSON text, synchronously: anything
 * else — nothing, an object, a promise — answers the call 500.
 */
export type SerializerCompiler =
  | ((input: SerializerCompilerInput) => (value: unknown) => string)
  | { compile(schema: object): (value: unknown) => string };

/** Which checks run. `input` defaults to true, `output` to false. */
export interface ValidationOptions {
  input?: boolean;
  output?: boolean;
}

/**
 * One level's validator and serializer settings — the host's (RpcServer,
 * PeerHost), the router's, the unit's (its reserved keys), the
 * procedure's, an `emits` entry's. Each field comes from the nearest level
 * that sets it; `null`/`false` takes a compiler back for this level and
 * below.
 */
/** The carriers `codec.carriers` names (protocol.md#packet-codecs). */
export type CodecCarrier = 'ws' | 'http' | 'sse' | 'port' | 'wt' | 'webrtc' | 'broker';

/**
 * What a negotiated packet codec does at a level: `true` types every
 * payload part, `false` turns every switch off; the object names them.
 */
export type CodecSettings =
  | boolean
  | {
      /** The payloads typed by their schemas (protocol.md#typed-payloads): every part, or by part. */
      payloads?: boolean | { args?: boolean; result?: boolean; data?: boolean; returns?: boolean };
      /** Where a typed payload is typed, by carrier; every one by default. */
      carriers?: Partial<Record<CodecCarrier, boolean>>;
      /** REST bodies in the codec's wire, for a client that asks. */
      rest?: boolean;
      /** An event's backplane envelope in the codec's wire. */
      backplane?: boolean;
    };

export interface SettingsLevel {
  validatorCompiler?: ValidatorCompiler | null | false;
  serializerCompiler?: SerializerCompiler | null | false;
  validation?: ValidationOptions;
  /** false: no serializer from this level down — JSON.stringify, no projection. Default true. */
  serializer?: boolean;
  /** What a negotiated packet codec does from this level down. */
  codec?: CodecSettings;
}

/** The levels that set where every queue under them stands: a host's and a router's. */
export interface QueueLevel {
  /** `queue.before` of the procedures that do not say. Default 'preHandler'. */
  queueBefore?: QueuePlace;
}

/** The `codec` settings once every level was read. */
export interface ResolvedCodecSettings {
  args: boolean;
  result: boolean;
  data: boolean;
  returns: boolean;
  carriers: Readonly<Record<CodecCarrier, boolean>>;
  rest: boolean;
  backplane: boolean;
}

/** A level's settings once every level above it was read. */
export interface ResolvedSettings {
  validatorCompiler: ((input: ValidatorCompilerInput) => CompiledValidator) | null;
  serializerCompiler: ((input: SerializerCompilerInput) => (value: unknown) => string) | null;
  input: boolean;
  output: boolean;
  serializer: boolean;
  codec: ResolvedCodecSettings;
  queueBefore: QueuePlace;
}

/** Every phase of the invocation may be given beside the handler: the procedure's own slice of the pipeline. */
export interface ProcedureOptions extends SettingsLevel, UnitHooks {
  handler: ProcedureHandler;
  access?: 'public' | 'session';
  /** This procedure's level of the per-call auth policy; refused on a public one. */
  auth?: ProcedureAuth | boolean;
  input?: Validator;
  output?: Validator;
  /** Maps this procedure onto a real REST endpoint. Calls only. */
  http?: HttpRoute;
  /** Declarative validation/serialization/docs; excludes input/output. */
  schema?: ProcedureSchema;
  /** Milliseconds; the call fails with code 408 when exceeded. */
  timeout?: number;
  /** Concurrency limit; overflow/starvation fails with code 503. */
  queue?: QueueOptions;
  meta?: Record<string, unknown>;
  /** Descriptor consumed by `wrpc types`; see {@link Signature}. */
  signature?: Signature;
  /** Inferred from an async generator handler; rarely written by hand. */
  kind?: 'call' | 'subscription';
  /**
   * The delivery policy of a queue consumer. Valid only on a procedure
   * inside a unit's `consumes` block; see `@alexify/wrpc/broker`.
   * @experimental
   */
  consume?: ConsumePolicy;
  /**
   * Runs the handler in a group of threads of the host's `workers`; the rest
   * of the lifecycle stays where the connection is. See
   * {@link WorkerProcedureOptions} and `@alexify/wrpc/worker`.
   * @experimental
   */
  worker?: false | null;
}

/** Which group of threads runs a handler, and how. */
export interface ProcedureWorker {
  /** The name of the group; may be left out where there is one. */
  group?: string;
  /**
   * The call has its thread to itself: for a handler that computes, which
   * would hold up whatever shares the thread with it. Default false; a
   * subscription, which has no end to wait for, is refused with it.
   */
  exclusive?: boolean;
}

/** A procedure whose handler runs in a group of threads: its context is a {@link WorkerContext}. */
export interface WorkerProcedureOptions extends Omit<ProcedureOptions, 'handler' | 'worker'> {
  worker: true | ProcedureWorker;
  handler: (context: WorkerContext, args: any, subscription: SubscriptionOptions) => unknown;
}

/** A procedure whose handler is the export of a file, loaded by the threads that run it. */
export interface WorkerFileProcedureOptions extends Omit<ProcedureOptions, 'handler' | 'worker'> {
  /**
   * `file`: an absolute path or a `file:` URL. `name`: the export; default
   * the default one (`module.exports` of a CommonJS file). Looked for as the
   * groups start.
   */
  worker: ProcedureWorker & { file: string; name?: string };
  handler?: undefined;
}

/**
 * The context of a handler that runs in a worker thread. What it holds are
 * copies, by structured clone; what it does is done where the client is, so
 * what answers at once in {@link Context} answers a promise here. The
 * client's own events, `context.request` and the `Client` of anybody else
 * stay in the other thread.
 */
export interface WorkerContext {
  /** Null for a call of `run()`, which no client made. */
  readonly client: WorkerContextClient | null;
  readonly server: WorkerContextServer | null;
  readonly session: { readonly token: string; state: Record<string, any> } | null;
  readonly uuid: string | null;
  readonly role: 'handler';
  readonly state: Record<string, unknown>;
  readonly signal: AbortSignal;
  readonly http: HttpReply | null;
  readonly log: WrpcLogWriter;
  readonly method: string;
  /** This thread's own, null for the handler of a file. */
  readonly procedure: Procedure | null;
  readonly meta: ClientMeta;
  readonly callMeta: Readonly<Record<string, unknown>>;
  /**
   * `session.state` itself where the call was admitted by its connection's
   * session and no `authenticate` function answered another: what is set on it
   * is set on the session. Else a copy.
   */
  readonly principal: Principal | null;
  readonly request: null;
  /** What outlives the call: without one, nothing more can be said for its client once it was answered. */
  watch(onAdmitted?: ((principal: Principal) => unknown) | null): IdentityWatch;
  join(room: string): Promise<boolean>;
}

export interface WorkerContextClient {
  readonly id: string;
  readonly source: string;
  /** A frozen copy, without what cannot be cloned. */
  readonly data: Readonly<Record<string, unknown>>;
  readonly persistent: boolean;
  readonly binary: boolean;
  readonly transportKind: string;
  readonly session: WorkerContext['session'];
  readonly rooms: Set<string>;
  in(room: string): boolean;
  join(room: string): Promise<boolean>;
  leave(room: string): Promise<boolean>;
  sendEvent(name: string, data?: unknown, options?: ServerSendOptions | null): void;
  ask(name: string, data?: unknown, options?: AskOptions): Promise<unknown>;
  createStream(name: string, size: number): Promise<WrpcWritable>;
  getStream(id: string): Promise<WrpcReadable>;
  startSession(token?: string, data?: Record<string, unknown>): Promise<boolean>;
  initializeSession(token?: string, data?: Record<string, unknown>): Promise<boolean>;
  finalizeSession(): Promise<boolean>;
  restoreSession(token: string): Promise<boolean>;
  close(): void;
}

export interface WorkerContextServer {
  readonly instanceId: string;
  to(...rooms: Array<string>): WorkerBroadcast;
  except(...clients: Array<WorkerContextClient>): WorkerBroadcast;
  /** How many received it where the client is. */
  broadcast(name: string, data?: unknown): Promise<number>;
  sendTo(
    clientId: string,
    name: string,
    data?: unknown,
    options?: ServerSendOptions & { room?: string },
  ): Promise<boolean>;
}

export interface WorkerBroadcast {
  to(...rooms: Array<string>): WorkerBroadcast;
  except(...clients: Array<WorkerContextClient>): WorkerBroadcast;
  local(): WorkerBroadcast;
  emit(name: string, data?: unknown, options?: ServerSendOptions | null): Promise<number>;
  ask(name: string, data?: unknown, options?: AskOptions): Promise<AskResult>;
}

/** What `workers` of a host is: `createWorkers()`, or `host.workers` inside a thread. */
export interface ProcedureWorkers {
  /** What a router's plan runs in the place of a procedure's handler; null for the handler itself. */
  runner(proc: Procedure, label: string): ((context: Context, args: unknown, options?: unknown) => unknown) | null;
}

/**
 * How a broker binding delivers a queue's messages into a consumer
 * procedure. Every field may be overridden at attach time
 * (`attachConsumers(server, broker, { 'unit.v1/source': { ... } })`).
 * @experimental
 */
export interface ConsumePolicy {
  /** The broker-side queue/topic; defaults to the `consumes` key. */
  queue?: string;
  /** The consumer group where the broker needs one; defaults to the queue. */
  group?: string;
  /** Unsettled messages held at once; at most the server's maxCalls. Default 16. */
  prefetch?: number;
  /** false disables retries (dead-letter on the first failure). */
  retry?:
    | false
    | {
        attempts?: number;
        backoff?: { base?: number; max?: number; factor?: number; jitter?: boolean };
        retryOn?: Array<number>;
      };
  /** Where exhausted or refused messages go; default `<queue>.dlq`, false drops them. */
  deadLetter?: string | false;
  /**
   * Who the consumer calls as. 'none' (default): no session — a procedure
   * with `access: 'session'` refuses to bind. 'service': one pseudo-session
   * for the binding. 'token': the session a message header's bearer token
   * restores.
   */
  identity?: {
    trust: 'none' | 'service' | 'token';
    session?: { token?: string; state?: Record<string, unknown> };
    header?: string;
  };
  /** Message headers copied into `context.callMeta` (lower-case names). */
  meta?: Array<string>;
  /** How a message body becomes the procedure's args; default JSON.parse. */
  args?: (body: string, headers: Record<string, string>) => unknown;
}

/** Same as ProcedureOptions minus the three a stream cannot mean. */
export type SubscriptionProcedureOptions = Omit<ProcedureOptions, 'queue' | 'timeout' | 'http'>;

export declare class Procedure {
  handler: ProcedureHandler;
  access: string;
  /** Its level of the auth policy, as it was written; null when it set none. The host's gate checks it. */
  readonly auth: ProcedureAuth | boolean | null;
  /** Its own level of the validator and serializer settings, as written (normalized). */
  readonly settings: SettingsLevel;
  input: Validator | null;
  output: Validator | null;
  timeout: number;
  meta: Record<string, unknown>;
  signature: Signature | null;
  http: HttpRoute | null;
  /** Normalized: `query` folded into `querystring`. */
  schema: ProcedureSchema | null;
  kind: 'call' | 'subscription';
  readonly subscription: boolean;
  /** The consumer policy, frozen; null outside a `consumes` block. */
  readonly consume: Readonly<ConsumePolicy> | null;
  /** Its `worker` option as it was written; null for a handler that runs where its call came to. */
  readonly worker: true | (ProcedureWorker & { file?: string; name?: string }) | null;
  constructor(options: ProcedureOptions | WorkerProcedureOptions | WorkerFileProcedureOptions);
  /** Milliseconds one call has: `timeout`, or the caller's own `budget` where that is shorter; 0 for no deadline. */
  limitOf(budget: number): number;
  invoke(context: Context, args: unknown, hooks?: Readonly<Record<string, ReadonlyArray<Hook>>>): Promise<unknown>;
  /** The value stream behind `{type:'subscribe'}`. */
  subscribe(
    context: Context,
    args: unknown,
    options?: Partial<SubscriptionOptions>,
    hooks?: Readonly<Record<string, ReadonlyArray<Hook>>>,
  ): AsyncIterableIterator<unknown>;
}

export interface ProcedureFactory {
  (options: ProcedureOptions | ProcedureHandler): Procedure;
  // Signatures of their own and not one union: the parameters of a handler
  // written in place would have no types in it.
  /** @experimental */
  (options: WorkerProcedureOptions): Procedure;
  /** @experimental */
  (options: WorkerFileProcedureOptions): Procedure;
  /**
   * Explicit spelling for a subscription — redundant when the handler is an
   * async generator (which is detected), required when it is a plain
   * function returning an async iterable.
   */
  subscription(options: SubscriptionProcedureOptions | SubscriptionHandler): Procedure;
  /** @experimental */
  subscription(options: Omit<WorkerProcedureOptions, 'queue' | 'timeout' | 'http'>): Procedure;
  /** @experimental */
  subscription(options: Omit<WorkerFileProcedureOptions, 'queue' | 'timeout' | 'http'>): Procedure;
}

export declare const procedure: ProcedureFactory;

/** A procedure with `worker` is written with `procedure()`. */
export type MethodDefinition = Procedure | ProcedureHandler | ProcedureOptions;

/**
 * Inbound (client -> server) event handlers. An event is a call that never
 * answers, so handlers are procedures too: access, input validation and
 * queueing all work the same way.
 */
export type EventsDefinition = Record<string, MethodDefinition>;

/**
 * A unit's methods, plus two reserved keys: `on` holds its inbound event
 * handlers and `hooks` its slice of the lifecycle pipeline. Neither is
 * usable as a method name.
 */
/**
 * A declared outbound (server → client) event: the `signature`-style shapes
 * of its data and of an ask's answer — what introspection and `wrpc types`
 * carry — and, this server's business alone, the schema its data is
 * serialized by and the entry's level of the serializer settings.
 */
export interface EmitsEntry {
  /** The data's shape — or a schema a typed payload is written by (a metaschema Schema). */
  data?: SignatureShape | { toSnapshot(): object };
  /** An ask's answer's shape, likewise. */
  returns?: SignatureShape | { toSnapshot(): object };
  /** fastify-shaped schemas; `data` is what the event's data is serialized by. */
  schema?: { data?: object; returns?: object };
  serializerCompiler?: SerializerCompiler | null | false;
  serializer?: boolean;
}

export interface UnitDefinition {
  on?: EventsDefinition;
  hooks?: UnitHooks;
  /** The unit's declared outbound events, by name. */
  emits?: Record<string, EmitsEntry>;
  /** The unit's level of the settings (reserved keys since 4.0, like `hooks`). */
  validatorCompiler?: ValidatorCompiler | null | false;
  serializerCompiler?: SerializerCompiler | null | false;
  validation?: ValidationOptions;
  serializer?: boolean;
  /** What a negotiated packet codec does for the unit (protocol.md#packet-codecs). */
  codec?: CodecSettings;
  /** The unit's level of the per-call auth policy — reserved since 4.0, no longer a method name. */
  auth?: UnitAuth | boolean;
  /**
   * Queue consumers: procedures a broker binding invokes per delivered
   * message, keyed by source queue. Unreachable by a call packet, and not
   * part of introspection. @experimental
   */
  consumes?: EventsDefinition;
  [method: string]:
    | MethodDefinition
    | EventsDefinition
    | UnitHooks
    | UnitAuth
    | ValidatorCompiler
    | SerializerCompiler
    | ValidationOptions
    | Record<string, EmitsEntry>
    | CodecSettings
    | boolean
    | null
    | undefined;
}

/**
 * Unit keys are 'unit' or 'unit.vN' ('auth.v1'); method values are procedures,
 * bare handler functions, or procedure option objects.
 */
export type RouterDefinition = Record<string, UnitDefinition>;

export interface MethodInfo {
  access: string;
  /** Present only on subscriptions; a client scaffolds a call otherwise. */
  kind?: 'subscription';
  meta?: Record<string, unknown>;
  signature?: Signature;
  /** The declarative REST mapping, when the procedure carries one. */
  http?: HttpRoute;
  /** Input schema parts (params/querystring/body) for client pre-validation. */
  schema?: { params?: object; querystring?: object; body?: object };
  /** The effective `auth.authz`, only under `introspection: { authz: true }`. */
  authz?: unknown;
}

/**
 * What the Serialization stage made of a packet's payload — the `result`
 * of a call's answer, the `data` of a feed's value or of an event — handed
 * to a transport's `send(packet, code, serialized)`: the payload's JSON text,
 * the attachments frame of the whole packet when it holds bytes, or
 * undefined for a packet to be written whole. `projected`: a serializer or
 * an onSend hook wrote it, so it is not the packet's own field.
 */
export interface SerializedPayload {
  field: 'result' | 'data' | 'error';
  payload: string | Uint8Array | undefined;
  projected: boolean;
}

/**
 * A packet as one frame — the codec's, the payload spliced into its
 * envelope, an attachments frame, or JSON: what a transport built by hand
 * (`attach`) writes for `send(packet, code, serialized)`.
 */
export declare function packetText(
  transport: { codec?: { encode(packet: object): string } | null; attachments?: boolean },
  packet: object,
  serialized?: SerializedPayload | null,
): string | Uint8Array;

/**
 * A router's plan for one procedure: the checks its levels turned on,
 * compiled (null where none runs), the serializer of its result, and the
 * settings they came from.
 */
export interface CompiledArtifacts {
  input: Validator | null;
  output: Validator | null;
  serialize: ((value: unknown) => string) | null;
  settings: ResolvedSettings;
  /** What runs in the place of the handler (`worker`), or null for the handler itself. */
  run: ((context: Context, args: unknown, options?: unknown) => unknown) | null;
}

/** defineRouter's options: the router's level of the settings, its hooks, REST and auth. */
export interface RouterOptions extends SettingsLevel, QueueLevel {
  /**
   * A schema needs its validator compiler at the router's own levels (the
   * router, a unit, a procedure): refused by defineRouter, where without it
   * the server that binds the router refuses one no level can compile.
   */
  strict?: boolean;
  /** The phases, or `defineHooks()` of them (`@alexify/wrpc/hooks`). */
  hooks?: RouterHooks | DefinedHooks<RouterHooks>;
  rest?: RestOptions;
  auth?: RouterAuth | boolean;
}

/** What a host hands bindHost(): its level of the settings, and its hooks. */
export interface HostLevel {
  settings?: SettingsLevel & QueueLevel;
  hooks?: RouterHooks | DefinedHooks<RouterHooks> | null;
}

/**
 * Router-level REST options. `version: 'path'` maps a versioned unit's
 * declared routes under a `/vN` prefix (`auth.v1` + `/auth/signIn` →
 * `/v1/auth/signIn`); a function receives the version token (`'v1'`) and the
 * declared path and returns the effective path. The default version stays
 * unprefixed, and `proc.http` (the declaration) is never mutated.
 */
export interface RestOptions {
  version?: 'path' | ((version: string, path: string) => string);
}

export declare class Router {
  constructor(definition?: RouterDefinition, options?: RouterOptions);
  /** One procedure's levels of the auth policy above the server's (router, unit, procedure), as written, top first. */
  authFor(proc: Procedure): ReadonlyArray<AuthLevel>;
  /** True when any level of this router set `auth`. */
  readonly hasAuth: boolean;
  /** Every procedure with a level of the auth policy: what a gate checks when a host is built. */
  authLevels(): IterableIterator<{ readonly label: string; readonly levels: ReadonlyArray<AuthLevel> }>;
  /**
   * Adds a unit after construction (how the fastify mirror lands units
   * discovered at onReady). Refuses an already-registered unit key.
   */
  addUnit(unitKey: string, definition: UnitDefinition): this;
  /** Adds a router-level hook after construction. Returns the router. */
  addHook<Phase extends keyof RouterHooks>(
    name: Phase,
    fn: Exclude<RouterHooks[Phase], ReadonlyArray<any> | undefined>,
  ): this;
  /** Counts up whenever the router's units change: what a cache of what it holds is checked by. */
  readonly epoch: number;
  /** The flattened pipeline for one procedure (host + router + unit + procedure). */
  hooksFor(proc: Procedure): Readonly<Record<string, ReadonlyArray<Hook>>>;
  /** The pipeline of a call to a method nothing answers: the host's and the router's hooks. */
  readonly rootHooks: Readonly<Record<string, ReadonlyArray<Hook>>>;
  /** True when any preParsing hook is registered: a host then hands payloads on as they arrived. */
  readonly parsesRaw: boolean;
  /** The guards `false` took back where a level above had one, as `unit/method: phase, phase`. */
  disabledHooks(): Array<string>;
  /** The plan for one procedure — null for one this router does not hold. */
  compiledFor(proc: Procedure): CompiledArtifacts | null;
  /** The plan of one procedure under compilers of its host's own, its levels' switches as they are. */
  planWith(
    proc: Procedure,
    label: string,
    compilers: {
      validatorCompiler?: ResolvedSettings['validatorCompiler'];
      serializerCompiler?: ResolvedSettings['serializerCompiler'];
    },
  ): CompiledArtifacts;
  /** One procedure's effective settings, every level read. */
  settingsFor(proc: Procedure): ResolvedSettings;
  /**
   * The schema a typed payload of `key` (`a:unit/method`, …) is written by,
   * the codec settings resolved for it and whether they type that part — or
   * null (protocol.md#typed-payloads).
   */
  payloadSource(key: string): { source: object; codec: ResolvedCodecSettings; enabled: boolean } | null;
  /** The codec settings an outbound event is published under (protocol.md#backplane). */
  eventCodec(name: string): ResolvedCodecSettings;
  /** The serializer of an outbound event's data (`emits.<e>.schema.data`), by its wire name. */
  eventSerializer(name: string): ((value: unknown) => string) | null;
  /** The check of an ask's answer (`emits.<e>.schema.returns`): the answer, or a WrpcError 400 thrown. */
  answerValidator(name: string): ((answer: unknown) => unknown) | null;
  /**
   * A copy bound to its host: the host's level of the settings under every
   * other level, its hooks in front of every other level's. What RpcServer
   * and PeerHost dispatch against; throws a ConfigError for a schema no
   * level can compile.
   */
  bindHost(host?: HostLevel, label?: string): Router;
  /** True when any procedure or event compiled a serializer. */
  readonly hasSerializers: boolean;
  /** The host's and the router's connection lifecycle hooks, consumed by the host. */
  readonly connectionHooks: { onConnect: ReadonlyArray<ConnectionHook>; onDisconnect: ReadonlyArray<ConnectionHook> };
  getProcedure(unit: string, version: string | undefined, method: string): Procedure | null;
  /** Handler for an inbound `{ type: 'event' }` packet, if the unit declares one. */
  getEventHandler(unit: string, version: string | undefined, name: string): Procedure | null;
  /** A unit's queue-consumer procedure, if it declares one. @experimental */
  getConsumer(unit: string, version: string | undefined, name: string): Procedure | null;
  /** Every declared queue consumer. @experimental */
  consumers(): Array<{ unitKey: string; unit: string; version: string; name: string; procedure: Procedure }>;
  /** `authz`: what answers a procedure's effective `auth.authz` — a gate's `authzOf`, under `introspection: { authz: true }`. */
  introspect(
    units?: Array<string> | null,
    options?: { schemas?: boolean; authz?: ((proc: Procedure) => unknown) | null },
  ): Record<string, Record<string, MethodInfo>>;
  /** True when at least one procedure declares an `http` mapping. */
  readonly hasRestRoutes: boolean;
  /**
   * Matches a verb + decoded path segments against the REST table: null
   * (unknown path), `{ allowed }` (known path, wrong verb — a 405), or the
   * full route.
   */
  matchRest(
    method: string,
    segments: Array<string>,
  ):
    | { proc: Procedure; unitKey: string; methodName: string; params: Record<string, string>; http: HttpRoute }
    | { allowed: Array<string> }
    | null;
  /** Every declared REST route — what a host adapter registers natively. */
  restRoutes(): Array<{ unitKey: string; methodName: string; proc: Procedure; http: HttpRoute }>;
  /** Returns a NEW router; on collision the other router's procedure wins. */
  merge(other: Router): Router;
}

/**
 * The fastify-shaped schema a host receives: the user's declaration with
 * wrpc's own lifecycle error statuses documented underneath (overridable,
 * removable with `false`).
 */
export declare function effectiveSchema(proc: Procedure): ProcedureSchema;

export declare function defineRouter(definition: RouterDefinition, options?: RouterOptions): Router;

// ---------------------------------------------------------------------------
// Per-call authentication and authorization (`auth`)

/**
 * Who an invocation runs as: by default the connection session's state, or
 * what an `authenticate` function returned. `expiresAt` (epoch ms) makes it
 * expire without a store read; `id` is the subject `revoke({ subject })` names.
 */
export interface Principal {
  id?: string;
  expiresAt?: number;
  [key: string]: unknown;
}

/** What an `authenticate` function is handed beside the context. */
export interface AuthenticateInput {
  /** The connection's session, or the one the packet's credential names. */
  session: Session | null;
  /**
   * The token to judge where no session of the connection says who the
   * caller is: the packet's own credential (its `auth` field), or the token
   * the connection or the request presented and the store does not know (a
   * JWT). Null for a connection that has its session.
   */
  credential: string | null;
  /** What the session, or the function before this one under `compose`, said. */
  principal: Principal | null;
}

/** Resolves who the caller is, per call; null refuses with 401 `invalid`. */
export type AuthenticateFunction = (
  context: Context,
  input: AuthenticateInput,
) => Principal | null | Promise<Principal | null>;

/**
 * What of its context a right written once finds wherever it is asked — of a
 * call, of a cluster ask, and by a client of its own calls.
 */
export interface RightsContext {
  readonly method: string | null;
  principal: Principal | null;
  /** What a right leaves here, the handler reads. */
  state: Record<string, any>;
}

/**
 * Decides a right before the payload is parsed, per call; anything but `true`
 * refuses with 403 `forbidden`. `extra.args` parses the args when they are
 * first read — unchecked: what they say is the caller's word. One typed
 * `PreAuthorizeFunction<RightsContext>` serves a client as well.
 */
export type PreAuthorizeFunction<RequestContext = Context> = (
  context: RequestContext,
  principal: Principal,
  authz: any,
  extra: HookExtra,
) => boolean | Promise<boolean>;

/**
 * Decides the right to the very thing a call names, once its args are parsed
 * and validated; anything but `true` refuses with 403 `forbidden`. Asked
 * again, with the same args, while a feed, a watch or a room of the call
 * lasts. What it loads can wait on `context.state` for the handler.
 */
export type AuthorizeFunction<RequestContext = Context> = (
  context: RequestContext,
  principal: Principal,
  authz: any,
  args: any,
  extra: HookExtra,
) => boolean | Promise<boolean>;

/**
 * What of a call's rights is asked again once it has its slot of a `queue`,
 * where it was given them before it waited.
 */
export interface AfterQueue {
  /**
   * A session that ended meanwhile is a 401, and a `recheck` that came asks
   * the rights again. Default true.
   */
  recheck?: boolean;
  /**
   * Rights given longer ago than this many milliseconds are asked again;
   * `'revalidate'` is the policy's own interval. Default 0: never by age.
   */
  maxAge?: number | 'revalidate';
}

/**
 * The per-call auth policy, shared by every level — server or host, router,
 * unit, procedure. Each level adds only its own fields (ServerAuth,
 * UnitAuth, ProcedureAuth). `true` / `false` are the `{ enabled }`
 * shorthands. Without `auth` anywhere, a session is checked as 3.1 did.
 */
export interface AuthPolicy {
  /** false: this level and the ones below keep the 3.1 check until a lower level enables it. */
  enabled?: boolean;
  /** 'connection': the cached principal only; 'call' (default): plus functions and `revalidate`. */
  authenticate?: 'connection' | 'call' | AuthenticateFunction;
  /** Asked before the payload is parsed; false drops every inherited one. */
  preAuthorize?: false | PreAuthorizeFunction;
  /** Asked once the args are parsed and validated; false drops every inherited one. */
  authorize?: false | AuthorizeFunction;
  /** Milliseconds between store reads of a connection's session (default 60000); 0 never; 'call' every call. */
  revalidate?: number | 'call';
  /** What a call that waited in a `queue` is asked again; false: nothing. Each field is a level's own. */
  afterQueue?: false | AfterQueue;
  /** How this level's functions join the inherited ones; inherited itself, default 'replace'. */
  merge?: 'replace' | 'compose';
}

/** The server's level: the policy plus what only a server has. */
export interface ServerAuth extends AuthPolicy {
  /** How a logout or `revoke()` reaches the other instances; default 'broadcast'. */
  revocation?: 'broadcast' | 'local';
  /** The WWW-Authenticate value of an HTTP 401, such as 'Bearer'. */
  challenge?: string;
  /** The longest per-packet credential accepted; default 8192. */
  maxCredentialBytes?: number;
}

/** A host's level (PeerHost, a broker binding): the policy alone. */
export type HostAuth = AuthPolicy;
/** A router's level (`defineRouter(units, { auth })`). */
export type RouterAuth = AuthPolicy;

/** A unit's level (its reserved `auth` key, since 4.0). */
export interface UnitAuth extends AuthPolicy {
  /** The default a procedure's `authz` object is merged over. */
  authz?: Record<string, unknown>;
}

/** A procedure's level (also an inbound event handler's). */
export interface ProcedureAuth extends AuthPolicy {
  /** Opaque to wrpc: the third argument of `preAuthorize` and `authorize`. */
  authz?: unknown;
}

/** A cluster responder's level (`cluster.respond(name, handler, { auth })`). */
export interface ClusterHandlerAuth extends AuthPolicy {
  /** 'principal': the caller an ask carries is checked before the handler; 'node': the asking node is trusted. */
  identity?: 'node' | 'principal';
  /** Opaque to wrpc: the third argument of `preAuthorize` and `authorize`. */
  authz?: unknown;
}

/** One level of the auth policy as a router keeps it: the value as written, checked by the host's gate. */
export interface AuthLevel {
  readonly level: 'router' | 'unit' | 'procedure';
  readonly value: AuthPolicy | boolean;
  /** What a ConfigError names. */
  readonly label: string;
}

/** A procedure's policy with every level resolved. */
export interface EffectiveAuthPolicy {
  readonly enabled: boolean;
  readonly identity: 'connection' | 'call';
  readonly revalidate: number | 'call';
  readonly authenticate: ReadonlyArray<AuthenticateFunction>;
  /** Whether it asks a right at all. */
  readonly asksRights: boolean;
  readonly preAuthorize: ReadonlyArray<PreAuthorizeFunction>;
  readonly authorize: ReadonlyArray<AuthorizeFunction>;
  /** What is asked again behind a queue; null for nothing. */
  readonly afterQueue: Readonly<{ recheck: boolean; maxAge: number }> | null;
  readonly authz: unknown;
}

/** The per-call gate a host runs (`@alexify/wrpc/auth/gate`'s createAuthGate). */
export interface AuthGate {
  /** The levels it puts on top of a router's, top first. */
  readonly levels: ReadonlyArray<Readonly<Record<string, unknown>>>;
  readonly challenge: string | null;
  readonly revocation: 'broadcast' | 'local';
  readonly maxCredentialBytes: number;
  /** Checks every level of `router` up front (a ConfigError names a bad one); returns the gate. */
  prepare(router: Router): this;
  /** The effective policy of `proc`, or null where it is off. */
  policyFor(router: Router, proc: Procedure): EffectiveAuthPolicy | null;
  /** The effective `authz` of `proc`, on or off. */
  authzOf(router: Router, proc: Procedure): unknown;
  /** Throws a ConfigError naming the first procedure whose effective `authz` is not JSON. */
  checkAuthz(router: Router): void;
  /**
   * null when the invocation may run — the principal is then on the context —
   * else the refusal (401, 403, 429, 503 or a function's own). A promise only
   * when something had to be asked. `credential`: the packet's own. `extra`:
   * what the functions read the args by; needed where the policy
   * `asksRights`.
   */
  check(
    client: Client,
    context: Context,
    policy: EffectiveAuthPolicy,
    credential?: string | null,
    extra?: HookExtra | null,
  ): Error | null | Promise<Error | null>;
  /**
   * The right to what the validated args name, of an invocation `check`
   * admitted: null, the refusal, or a promise of either.
   */
  authorize(
    client: Client,
    context: Context,
    policy: EffectiveAuthPolicy,
    args: unknown,
    extra?: HookExtra | null,
  ): Error | null | Promise<Error | null>;
  /** Whether a call that waited in a queue may still run: answers as `check` does. */
  afterQueue(client: Client, context: Context, policy: EffectiveAuthPolicy): Error | null | Promise<Error | null>;
  /** The same admission for a principal another node asserted (a cluster ask). */
  admitPrincipal(
    host: { log: WrpcLogger; otel?: object },
    context: {
      method: string;
      cluster: true;
      from: string;
      principal: Principal | null;
      state: Record<string, unknown>;
    },
    principal: Principal | null,
    auth: Readonly<Record<string, unknown>> | null,
    extra?: HookExtra | null,
  ): Promise<Error | null>;
  /** The right of a principal `admitPrincipal` admitted to what the ask's data names. */
  authorizePrincipal(
    host: { log: WrpcLogger; otel?: object },
    context: object,
    auth: Readonly<Record<string, unknown>> | null,
    data: unknown,
    extra?: HookExtra | null,
  ): Promise<Error | null>;
  /**
   * Keeps what an invocation admitted under watch — a feed, or a call's
   * `Context#watch` — its controller aborted with the refusal that ends it.
   * Under `policy` null nothing admitted the invocation: it follows the
   * connection's own identity — judged at once where nobody had and a
   * function can, refused at once where it is over. Answers the entry it
   * keeps, or null for nothing to watch (the controller aborted where it was
   * refused). `outlives`: whether it may last longer than its invocation.
   */
  watch(
    client: Client,
    controller: AbortController,
    policy: EffectiveAuthPolicy | null,
    context: Context,
    onAdmitted?: ((principal: Principal) => unknown) | null,
    outlives?: boolean,
  ): object | null;
  unwatch(client: Client, controller: AbortController): void;
  /**
   * An invocation ended without a yes of its `authorize`: what it left behind
   * ends with `refused`, or a `403`.
   */
  withdraw(client: Client, context: Context, refused?: Error | null): void;
  /** The connection's session ended: the feeds it admitted end with it. */
  sessionEnded(client: Client, reason?: 'revoked' | 'expired'): void;
  /** The connection has another session (a renewed token): its feeds go on if the caller is the same. */
  sessionReplaced(client: Client): void;
  /**
   * Asks about `subject`'s identities on this connection now; answers how
   * many, by its deadline whatever hangs. A look that says nothing is asked
   * again, and ends `403` after the last of three.
   */
  recheck(client: Client, subject: string): Promise<number>;
  /** Whether anything this connection holds is `subject`'s: synchronous, allocates nothing. */
  holds(client: Client, subject: string): boolean;
  /** Ends what `names` names on this connection; answers how many holders that was. */
  revoke(
    client: Client,
    names: (holder: object, token: string | undefined, id: string | undefined) => boolean,
    reason?: 'revoked' | 'expired',
  ): number;
}

// ---------------------------------------------------------------------------
// Sessions

/** Structural store contract — anything with this shape plugs in. */
export interface SessionStore {
  /**
   * Optional sliding expiry: called on restore, because restoring IS active
   * use. A store without it keeps absolute TTLs — a valid policy too.
   */
  touch?(token: string, options?: { subject?: string }): Promise<unknown> | unknown;
  get(token: string): Promise<State | null>;
  /**
   * `create` is true for the write that makes the row and false for every
   * write after it; a store MAY answer `false` to an update of a row that
   * is gone, which ends the session instead of resurrecting it. A store
   * that ignores the option writes as before. `subject` is the state's `id`,
   * said only to a store with `deleteBySubject`.
   */
  set(token: string, data: State, options?: { create: boolean; subject?: string }): Promise<void | boolean>;
  delete(token: string, options?: { subject?: string }): Promise<void>;
  /**
   * Optional (since 4.0): deletes every row of a subject but the one of
   * `exceptToken`, and answers how many — what makes `RpcServer#revoke({
   * subject })` hold past a reconnect and over HTTP.
   */
  deleteBySubject?(subject: string, exceptToken?: string): Promise<number> | number;
}

export interface MemorySessionStoreOptions {
  /** LRU cap; 0 disables it. Default 10000. */
  maxSessions?: number;
  /** Entry lifetime in ms; 0 disables expiry. Default 24h. */
  ttl?: number;
  now?: () => number;
}

/**
 * Bounded in-memory store (LRU + TTL). Sessions outlive their connection,
 * so production deployments should inject a real store instead.
 */
export declare class MemorySessionStore implements SessionStore {
  touch(token: string): Promise<void>;
  constructor(options?: MemorySessionStoreOptions);
  readonly size: number;
  get(token: string): Promise<State | null>;
  set(token: string, data: State, options?: { create?: boolean; subject?: string }): Promise<boolean>;
  delete(token: string): Promise<void>;
  deleteBySubject(subject: string, exceptToken?: string): Promise<number>;
}

export declare class Session {
  token: string;
  state: State;
  constructor(token: string, data: State, save?: (data: State) => void);
  /** True once finalized: a save still queued for it does not land. */
  readonly ended: boolean;
  /** The hash of its token, once a revocation asked for it. */
  tokenHash: string | null;
  /** Why it ended: `'revoked'` (a logout, a revocation) or `'expired'` (its row is gone); null while it lives. */
  readonly endReason: 'revoked' | 'expired' | null;
  /** When the store last vouched for it (epoch ms). */
  readonly readAt: number;
  /** Marks the session finalized (Client.finalizeSession calls it); `'revoked'` by default. */
  end(reason?: 'revoked' | 'expired'): void;
  /** The one listener of its end: the connection that holds it sets it. */
  onEnd(listener: (reason: 'revoked' | 'expired') => void): void;
}

export interface CookieOptions {
  name?: string;
  path?: string;
  httpOnly?: boolean;
  secure?: boolean;
  sameSite?: 'Strict' | 'Lax' | 'None';
  maxAge?: number | null;
}

/**
 * Where the session token lives on the wire — injected like a codec or a
 * logger, checked structurally (`isTokenTransport`). The cookie default
 * keeps the behaviour wrpc always had; a bearer or payload strategy is one
 * object.
 */
export interface TokenTransport {
  /** The token this request presents, or null. */
  read(request: { headers?: Record<string, string | Array<string> | undefined>; url?: string }): string | null;
  /**
   * A Set-Cookie-style response header value to stamp (HTTP transports
   * only), or null when the carrier cannot stamp one — a bearer strategy
   * returns null and the signIn handler hands tokens back in its result.
   */
  write(token: string): string | null;
  /** Optional: the deleting stamp. */
  clear?(): string | null;
  /**
   * True when the BROWSER attaches the credential without script (a
   * cookie) — which is what the safe-method CSRF rule exists for. A
   * non-ambient carrier is exempt from that rule.
   */
  ambient?: boolean;
}

export declare function isTokenTransport(value: unknown): value is TokenTransport;

export interface SessionsOptions {
  store?: SessionStore;
  cookie?: CookieOptions;
  generateToken?: () => string;
  /** The injected token carrier; the cookie default is byte-identical. */
  transport?: TokenTransport;
}

declare class SessionManager {
  store: SessionStore;
  generateToken: () => string;
  cookie: CookieOptions & { name: string; path: string };
  /** The active token carrier (the cookie default unless injected). */
  transport: TokenTransport;
  /** Until when a store that keeps failing its re-reads is not asked (epoch ms); 0 while it is. */
  readonly retryAt: number;
  create(token?: string, data?: State): Session;
  restore(token: string): Promise<Session | null>;
  /** `restore`, held to the read deadline: what a packet credential stands for. */
  lookup(token: string): Promise<Session | null>;
  /**
   * Reads a live session's row again into its own `state`: false once the
   * row is gone, which ends it as `'expired'`. Rejects when the store failed,
   * did not answer in time, or is being rested.
   */
  revalidate(session: Session): Promise<boolean>;
  /** A revocation, as the token hashes a backplane carries: the reads in flight are held against it. */
  revoked(spec: { token?: string; subject?: string; except?: string }, done?: boolean): void;
  /** Deletes the row; false when the store failed (logged). */
  destroy(token: string, state?: State | null): Promise<boolean>;
  /** Deletes the rows of a subject but one; null when the store cannot or failed (logged). */
  destroySubject(subject: string, except?: string): Promise<number | null>;
  cookieHeader(token: string): string;
  cookieDeleteHeader(): string;
  readToken(cookies: Record<string, string>): string | null;
}
export type { SessionManager };

export function createProxy<T extends object>(data: T, save?: (data: T) => void): T;

// ---------------------------------------------------------------------------
// Rooms

/**
 * Named groups of clients, on top of the ordinary `{ type: 'event' }`
 * packets. The registry owns both directions — which clients a room holds
 * and which rooms a client joined — so a disconnect only has to call
 * `leaveAll`.
 */
export declare class RoomRegistry {
  constructor(options?: {
    /** Fires when a room gains its first member (backplane subscribe). */
    onSubscribe?: (room: string) => void;
    /** Fires when a room loses its last member (backplane unsubscribe). */
    onUnsubscribe?: (room: string) => void;
    /** Fires on EVERY successful join — the cluster's presence deltas. */
    onJoin?: (room: string, client: Client) => void;
    /** Fires on EVERY successful leave. */
    onLeave?: (room: string, client: Client) => void;
  });
  /** Number of non-empty rooms. */
  readonly size: number;
  list(): Array<string>;
  members(room: string): Set<Client>;
  count(room: string): number;
  has(room: string): boolean;
  roomsOf(client: Client): Set<string>;
  /** True when the client was not already a member. */
  join(client: Client, room: string): boolean;
  leave(client: Client, room: string): boolean;
  leaveAll(client: Client): void;
  clear(): void;
}

/**
 * An immutable, chainable delivery target: every modifier returns a NEW
 * Broadcast, so a stored `server.to('chat')` cannot be mutated by a later
 * `.except()` elsewhere.
 */
export declare class Broadcast {
  /**
   * Union, not intersection: `to('a').to('b')` reaches either room.
   * `to()` with no rooms narrows to NOBODY — a computed room list that came
   * back empty must not fall back to every connected client.
   */
  to(...rooms: Array<string>): Broadcast;
  except(...clients: Array<Client>): Broadcast;
  /** Suppresses the backplane publish; the event stays on this instance. */
  local(): Broadcast;
  /** The targeted rooms, or null when the target is every client. */
  readonly rooms: Array<string> | null;
  /**
   * Sends `{ type: 'event', name, data }` and returns how many clients
   * received it LOCALLY — remote instances are reached through the
   * backplane, whose delivery this number says nothing about.
   */
  /**
   * `unreliable: true`: a datagram to every recipient whose transport has
   * them, reliable to the rest; the flag crosses the backplane.
   * `compress: false`: sent uncompressed to every recipient that
   * negotiated permessage-deflate. The packet is serialized — and, on the
   * built-in engine, framed and deflated — ONCE for the whole fan-out.
   */
  emit(name: string, data?: unknown, options?: BroadcastEmitOptions | null): number;
  /**
   * Emits to every matching client — every instance's members included,
   * unless `local()` — and waits for each one's answer (registered
   * client-side with `client.respond(name, fn)`). Never rejects:
   * per-client failures are collected in `errors`.
   */
  ask(name: string, data?: unknown, options?: AskOptions): Promise<AskResult>;
}

export interface AskOptions {
  /** Per-client answer timeout in ms; default 7000. */
  timeout?: number;
}

export interface AskResult {
  /** Values the responders returned, in settlement order. */
  answers: Array<unknown>;
  /** Per-client failures: 501 no responder, 408 timeout, 503 disconnect. */
  errors: Array<{ message: string; code: number; details?: unknown }>;
  /** How many clients were asked, cluster-wide. */
  expected: number;
  /** True when a remote instance never answered inside the timeout. */
  incomplete: boolean;
}

/**
 * What a handler reaches through `context.server` — the part of a host
 * that addresses connected clients. `RpcServer` is one (it adds sessions,
 * the cluster, `sendTo`; narrow with `instanceof RpcServer` to reach them);
 * a WebRTC `PeerHost` is another, which is why this is a contract and not
 * the server class.
 */
export interface ClientHost {
  readonly router: Router;
  readonly rooms: RoomRegistry;
  readonly instanceId: string;
  /** The connected client with this id; undefined when not on this host. */
  getClient(id: string): Client | undefined;
  /** Chainable, immutable targeting: `to('a').except(c).emit(name, data)`. */
  to(...rooms: Array<string>): Broadcast;
  except(...clients: Array<Client>): Broadcast;
  /** Every connected client; returns how many received it locally. */
  broadcast(name: string, data?: unknown): number;
}

export interface ErrorOptions {
  id?: string;
  error?: Error;
}

/**
 * What the peer presented when the connection was made. Frozen. `headers`
 * and `data` are PEER-CONTROLLED — labels for logs, metrics and feature
 * gates, never an authorization input: authorization is the session's job.
 */
export interface ClientMeta {
  /** Client-declared metadata (the client's `meta` option); `{}` when none. */
  readonly data: Readonly<Record<string, unknown>>;
  /** Request/upgrade headers; `{}` on a worker port. */
  readonly headers: Readonly<Record<string, string | Array<string> | undefined>>;
  /**
   * The names in `headers` the peer DECLARED on a ws handshake (a label it
   * attached through a carrier — subprotocol token, query — rather than a
   * header the connection carried); `[]` elsewhere.
   */
  readonly declared: ReadonlyArray<string>;
  /** The request/upgrade URL with its query string; `''` on a worker port. */
  readonly url: string;
  readonly remoteAddress: string;
  /** The negotiated WebSocket subprotocol; `''` off ws. */
  readonly protocol: string;
}

/**
 * The request of the host framework an invocation came with. Empty here:
 * wRPC imports no framework — an application names its own once, and
 * `context.request` is typed everywhere:
 *
 *   declare module '@alexify/wrpc' {
 *     interface HostRequest extends FastifyRequest {}
 *   }
 */
export interface HostRequest {}

export declare class Context {
  client: Client;
  /**
   * The host framework's request this invocation came with — inside fastify
   * the FastifyRequest: of the request itself, or of the handshake for a
   * call on a connection — and null where the host has none. A call that is
   * one of many on a request (a connection's, a batch's) has an object of
   * its own over it: what is written there is this call's, what is not is
   * read from the handshake. Its `headers.authorization` is the call's own
   * credential where it brought one, and `body`, `params` and `query` are
   * the call's args once they are parsed.
   */
  readonly request: HostRequest | null;
  uuid: string;
  /** Which side of the call this is: a host's invocation is the one that answers. */
  readonly role: 'handler' | 'caller';
  state: Record<string, unknown>;
  /**
   * Aborted when the caller cancels, unsubscribes, or disconnects. A handler
   * that awaits anything long-lived should pass it along; one that ignores
   * it runs to completion and has its result dropped.
   */
  readonly signal: AbortSignal | null;
  readonly session: Session | null;
  /** The REST response seam; null except on a REST call (see HttpReply). */
  readonly http: HttpReply | null;
  /**
   * The server this call arrived on — how a handler reaches rooms
   * (`context.server.to(room).emit(...)`) without closing over a server
   * that could not exist before the router it was built from.
   */
  readonly server: ClientHost | null;
  /**
   * A child of the connection's logger bound to this call's uuid — the
   * documented way to log from a handler: `context.log.info(...)`.
   */
  readonly log: WrpcLogWriter;
  /**
   * The wire target of this invocation — `'unit/name'` or `'unit.vN/name'`
   * for calls and subscriptions, the event name verbatim for inbound
   * events; null on a context built without a target.
   */
  readonly method: string | null;
  /** The procedure (or event handler) resolved for this invocation. */
  readonly procedure: Procedure | null;
  /** The connection's presented metadata — `client.meta`, mirrored. */
  readonly meta: ClientMeta;
  /**
   * The caller's per-invocation metadata (the packet's optional `meta`
   * field, sanitized: plain object, size-capped, `__proto__` dropped,
   * frozen). A frozen EMPTY object when the packet carried none — never
   * null, so `context.callMeta.idem` needs no `?.`. Deliberately outside
   * schema validation; a label, never an authorization input.
   */
  readonly callMeta: Readonly<Record<string, unknown>>;
  /** Who the invocation runs as once a per-call gate admitted it; null where none runs. */
  principal: Principal | null;
  /** The gate's record of who it admitted the invocation as: the gate's to write and read. */
  admission: Record<string, unknown> | null;
  /** What its rights are asked with: the gate's to write and read. */
  grant: Record<string, unknown> | null;
  /**
   * A watch of the identity this invocation was admitted as, for what
   * outlives it — `signal` aborts with the refusal a feed would end with
   * once that identity is over on the connection, and with a ClosedError
   * when the connection goes (see `Client#watchIdentity`).
   */
  watch(onAdmitted?: ((principal: Principal) => unknown) | null): IdentityWatch;
  /**
   * Joins `room` for as long as this invocation's identity lasts on the
   * connection (`Client#joinAs`) — where `client.join` is for good. Answers
   * whether the membership is new.
   */
  join(room: string): boolean;
  constructor(
    client: Client,
    signal?: AbortSignal | null,
    target?: { method?: string; procedure?: Procedure; callMeta?: Record<string, unknown> | null } | null,
  );
}

/** What `Context#watch` answers. */
export interface IdentityWatch {
  /**
   * Aborts once the identity is over on this connection — `reason` a
   * `WrpcError` 401 (`revoked`, `expired`, `invalid`) or 403 `forbidden` — or
   * with a ClosedError when the connection goes. A credential renewed for
   * the same caller does not abort it.
   */
  readonly signal: AbortSignal;
  /** Lets go of it: nothing is checked for it any more. Idempotent. */
  release(): void;
}

export class Client extends Emitter {
  /**
   * Instance-prefixed (`<instanceId>.<generateId()>`), so the id itself
   * addresses the instance holding the connection — what lets a cluster
   * command for one client travel as one message to one node.
   */
  readonly id: string;
  /**
   * The application's bag, carried by cluster descriptors (fetchClients).
   * wrpc itself never reads it — socket.io's `socket.data`.
   */
  data: Record<string, unknown>;
  source: string;
  session: Session | null;
  /** The host's per-call auth gate, or null (the 3.1 session check). */
  gate: AuthGate | null;
  /** The gate's memory of this connection's session; the gate's to read and replace. */
  authState: Record<string, unknown> | null;
  /** Whether the request or handshake presented a token at all (a 401 then says `invalid`). */
  presentedToken: boolean;
  /** That token when the store knows no session by it: an `authenticate` function's to judge. */
  unknownToken: string | null;
  /** While the store owes this connection its session (it was down at connect): what `ready` asks again through. */
  recovery: { attempt(): Promise<void> } | null;
  /** Makes `session` the connection's: its end — a logout elsewhere, a revocation, a row gone — is the connection's to hear. */
  holdSession(session: Session): void;
  /**
   * What `context.watch()` calls: a watch of the identity `context` was
   * admitted as — revoked, signed out, expired, another user's sign-in on
   * the connection, a right a look found taken away. An invocation the gate
   * did not admit (a public procedure, a hook's `createContext()`) follows
   * the connection's session where there is one; without a gate only the
   * close ends it. `onAdmitted(principal)` hears every look that passed. A
   * connection holds `maxSubscriptions` of them at most: past that, a 429.
   */
  watchIdentity(context: Context, onAdmitted?: ((principal: Principal) => unknown) | null): IdentityWatch;
  /**
   * What `context.join()` calls: `room` joined for as long as the identity
   * `context` was admitted as lasts on this connection. It is left once that
   * identity is over and no other identity's call keeps the room, and the
   * peer is sent `system/rooms-left` with `{ rooms, code, reason }`. A room
   * joined with `join` stays for good; with nothing to follow (no gate, a
   * connection that is nobody) the room is joined for good.
   */
  joinAs(context: Context, room: string): boolean;
  /** True for transports that stay open (WebSocket, worker port). */
  readonly persistent: boolean;
  /**
   * True once the connection is gone: it joins no room any more — through
   * `join` or the registry — and a stream opened on it is not swept.
   */
  readonly gone: boolean;
  /**
   * The protocol revision this connection speaks (protocol.md#versioning):
   * 2 when the peer reads framed messages, 1 for a 1.0 peer — whose bytes
   * arrive, and are sent, as the JSON 1.0 made of them — and on every SSE
   * channel, which is text-only.
   */
  readonly revision: 1 | 2;
  /**
   * Whether bytes in a packet leave this connection as an attachments frame:
   * false at revision 1, and under the server's `attachments: false` or a
   * packet codec.
   */
  readonly attachments: boolean;
  /** The packet codec this connection's packets are framed by (or a REST route's body codec), null for JSON. */
  readonly codec: WrpcCodec | WrpcConnectionCodec | null;
  /**
   * The token of the host's negotiated codec a port's first ping offered
   * (`codec`), as the host picks it — or null (protocol.md#packet-codecs).
   */
  selectCodec(offered: unknown, carrier: string): string | null;
  /** Every packet of this connection from now on in the codec of `token`. */
  openCodec(token: string, carrier?: string): void;
  /** The indices of a typed-payload offer (`pt` on a ping) this connection types from now on. */
  agreePayloads(offer: unknown): ReadonlyArray<number>;
  /** The host this client belongs to (an RpcServer, a PeerHost); null for a standalone Client. */
  readonly server: ClientHost | null;
  /**
   * What the peer presented when the connection was made (headers, url,
   * negotiated subprotocol, client-declared metadata). Frozen; the
   * peer-controlled parts are labels, never authorization inputs.
   */
  readonly meta: ClientMeta;
  /** Settles once the cookie-based session restore (if any) finished. */
  sessionReady: Promise<unknown>;
  /**
   * What dispatch gates on: the session restore PLUS the settled onConnect
   * hooks. Two promises on purpose — an onConnect hook may `await
   * client.sessionReady`, so folding the hooks into that same promise would
   * make such a hook wait for itself. Never rejects.
   */
  ready: Promise<unknown>;
  /** True once `ready` has resolved — what lets the dispatcher skip the await per call. */
  readonly isReady: boolean;
  /** The REST response seam (Context.http); null except on a REST call. */
  http: HttpReply | null;
  /**
   * The streams the PEER announced here, by id — what `getStream()` answers
   * and `maxStreams` caps. A `createStream()` writable is not kept in it.
   */
  streams: Map<string, WrpcReadable>;
  /** In-flight calls, by id — what `{type:'cancel'}` reaches. */
  calls: Map<string, AbortController>;
  /** The events that wait behind the hooks of the ones before them; null until one passed hooks. */
  eventQueue: { readonly size: number } | null;
  /** The host framework's request the invocations of this client come with (`context.request`), or null. */
  hostRequest: HostRequest | null;
  /** Whether several of them come with the same one: a connection's, a batch's. */
  hostShared: boolean;
  /** How many events of this connection found no room there (`eventOrder.limit`). */
  eventsDropped: number;
  /** True where the host answers errors in a format of its own, which no onSend hook is handed. */
  readonly ownsErrors: boolean;
  /**
   * An endpoint's result that leaves as the handler made it — text under a
   * `Content-Type` of its own, bytes, a stream — as the Serialization stage
   * hands it on; null for every other.
   */
  ownBody(result: unknown): {
    field: 'result';
    payload: string | Uint8Array | undefined;
    projected: true;
    isOwn: true;
    stream?: unknown;
  } | null;
  /** Live subscriptions, by id — what `{type:'unsubscribe'}` reaches. */
  subscriptions: Map<string, AbortController>;
  maxSubscriptions: number;
  maxCalls: number;
  /** Binary streams the peer may hold open here; past it a `stream` packet answers 429. */
  maxStreams: number;
  /** Binary streams this end may have open towards the peer; past it `createStream()` throws a 429. */
  maxOutboundStreams: number;
  /**
   * Bytes the peer's streams may hold on this connection. Past it a stream
   * nobody reads yet fails with 413; a stream being read is held back
   * instead — its socket paused, or its sender told a limit — and fails only
   * where neither can be done (`paced`). Yours to change, per connection: it
   * is read for every chunk.
   */
  maxStreamBuffer: number;
  /** Milliseconds a stream of the peer's may go without a reader and without a byte before it fails with 408. */
  streamIdleTimeout: number;
  /** Milliseconds a stream this end sends may stand at one limit of its receiver's before it is stopped with 408. */
  streamHoldTimeout: number;
  /** Milliseconds the observers of a failure may hold its answer up (RpcServerOptions.observerTimeout). */
  observerTimeout: number;
  /** Bytes of args its watches and rooms may keep (RpcServerOptions.maxHeldArgs). */
  maxHeldArgs: number;
  /** A hook that only observes threw: a `hook.error` line, and nothing more. */
  hookFailed(phase: string, error: unknown): void;
  /** One did not settle in the time observers have: a `hook.stalled` line. */
  hookStalled(phase: string): void;
  /**
   * True when the carrier can hold the peer back while a stream's reader is
   * behind — a socket that is paused (the built-in WebSocket engine,
   * WebTransport). False on uWebSockets.js and on whatever `attach()` binds
   * (a WebRTC channel, a broker session): there, what a reader is behind by
   * counts against `maxStreamBuffer` like an unread stream's.
   */
  paced: boolean;
  /**
   * Where `paced`: what the peer's streams have queued on this connection,
   * counted as it comes and goes — null until the peer announces a stream,
   * and on a carrier that cannot pause.
   */
  ledger: StreamLedger | null;
  /** True once this peer has broken the stream protocol on this connection: the first time is logged as a warning. */
  violated: boolean;
  /** True when the session store could not be asked for this client's token: a session procedure answers 503, not 403. */
  sessionUnavailable: boolean;
  /** Context uuids and server-side stream ids; injectable via RpcServerOptions. */
  generateId: () => string;
  /** The connection-scoped log writer (peer binding included). */
  readonly log: WrpcLogWriter;
  /** The server's telemetry writer; disabled-shaped when unconfigured. */
  readonly otel: object;
  /** 'ws' | 'http' | 'sse' | 'event' — a metric attribute and a log field. */
  readonly transportKind: string;
  /** The per-message compression the peer negotiated for its own frames (a Node ws client's `compression`), or null. */
  readonly compression: { readonly id: string; readonly threshold: number } | null;
  /**
   * @experimental (`@alexify/wrpc/encryption`, whole — may change in a minor.)
   * The facts of a session-encrypted connection once its handshake is done,
   * null on one that is not. An `onConnect` hook that awaits
   * `client.sessionReady` reads it: `remoteStatic` is the client's
   * authenticated key under XX.
   */
  readonly encryption: EncryptionInfo | null;
  /** What a host-built client (a broker binding) tells its spans: their kind, or null for the server's own. */
  spanKind: number | null;
  /** …and extra span attributes (`messaging.*` for a consumed message), or null. */
  spanAttributes: Record<string, string | number | boolean> | null;
  /** False on a text-only transport (SSE), where binary streams cannot go. */
  readonly binary: boolean;
  /** Resolves when the transport drained, when it closed, or when `signal` aborts. */
  drain(signal?: AbortSignal | null): Promise<void>;
  error(code: number, options?: ErrorOptions): void;
  /**
   * Returns false when the transport is above its high-water mark.
   * `compress: false` sends this packet uncompressed on a transport that
   * negotiated permessage-deflate (ignored elsewhere).
   */
  send(packet: object, options?: { code?: number; method?: string; compress?: boolean }): boolean;
  /**
   * Writes an ALREADY-serialized packet. With `unreliable: true`, as a
   * datagram where the transport can; reliably otherwise. `compress: false`
   * as on sendEvent.
   */
  sendRaw(text: string, options?: ServerSendOptions | null): boolean;
  /**
   * The fan-out seam: one `SharedMessage` for every recipient of a
   * broadcast. The text is serialized once; a transport with a
   * prepared-frame path (the built-in engine) encodes and deflates it once
   * into `frames` for every recipient after the first. Transports without
   * it write the text. Returns the backpressure signal.
   */
  sendShared(message: SharedMessage, options?: ServerSendOptions | null): boolean;
  /**
   * The context a call runs under. The runtime also takes the call's target
   * as a second argument and `send()` a pre-serialized text — both are the
   * dispatcher's own (internal), deliberately left out of this signature.
   */
  createContext(signal?: AbortSignal | null): Context;
  /** The LOCAL Emitter emit — nothing reaches the wire; that is sendEvent. */
  emit(name: EventName, data?: unknown): Promise<void>;
  /** Sends a `{type:'event'}` packet to this peer; `name` is 'unit/event'. */
  /**
   * `unreliable: true` sends the event as a datagram where the transport
   * has them (WebTransport) — lossy and unordered — and reliably everywhere
   * else; the application code is the same either way.
   */
  sendEvent(name: string, data?: unknown, options?: ServerSendOptions | null): void;
  /**
   * A call in the other direction: sends `{type:'event', name, data, id}`
   * and resolves with what the peer's responder returns (registered
   * client-side with `client.respond(name, fn)`). Rejects with 408 on
   * timeout, 503 when the connection drops, 501 when the peer has no
   * responder.
   */
  ask(name: string, data?: unknown, options?: AskOptions): Promise<unknown>;
  /**
   * The bookkeeping half of ask(), for a caller that writes the packet
   * itself (Broadcast.ask's encode-once fan-out).
   */
  /** `name`: the asked event's wire name, whose `emits` entry may declare `schema.returns` to check the answer by. */
  expectAnswer(id: string, timeout?: number, name?: string | null): Promise<unknown>;
  /** Routes an inbound `callback` to its pending ask; false when none. */
  settleAnswer(packet: {
    id: string;
    result?: unknown;
    error?: { message: string; code: number; details?: unknown };
  }): boolean;
  /** Diagnostics for inbound packets with no id to answer on. */
  warn(message: string): void;
  /** Joins a room; false when already a member, or when the connection is gone. */
  join(room: string): boolean;
  leave(room: string): boolean;
  in(room: string): boolean;
  /** The rooms this client is in — a copy, safe to iterate while leaving. */
  readonly rooms: Set<string>;
  getStream(id: string): WrpcReadable;
  /**
   * Opens a stream towards the peer and announces it. Throws an
   * `ArgumentError` for a name or a size that is none, and a `WrpcError` of
   * `429` (`Too many open streams`) once `maxOutboundStreams` of them are
   * open — thrown from a handler, that is its call's answer.
   */
  createStream(name: string, size: number): WrpcWritable;
  /**
   * Arms the sweep behind `streamIdleTimeout`, while this client holds
   * streams of either direction: what the peer announced and nobody reads,
   * and what this end sends to a receiver that holds it back and went
   * silent. What the dispatcher calls when it registers one, and
   * `createStream()`; a host with a dispatch of its own calls it too.
   */
  watchStreams(): void;
  /**
   * The peer's word on a stream this end is sending — a `callback` error
   * packet on the stream's id: its reader let go of it (`499`), or it
   * failed there. The writable closes with that error
   * (`WrpcWritable.cancel`). Answers whether an open stream was told. What
   * the dispatcher calls; a host with a dispatch of its own calls it too.
   */
  cancelStream(packet: { id: string; error: { message?: unknown; code?: unknown } }): boolean;
  /**
   * The peer's word on how far a stream this end is sending may go — a
   * `stream` packet of status `limit` on the stream's id, from a receiver
   * whose carrier cannot hold this end back any other way. The writable
   * keeps to it (`WrpcWritable.pace`). What the dispatcher calls; a host
   * with a dispatch of its own calls it too.
   */
  paceStream(packet: { id: string; limit: number }): void;
  initializeSession(token?: string, data?: State): boolean;
  finalizeSession(): Promise<boolean>;
  startSession(token?: string, data?: State): boolean;
  restoreSession(token: string): Promise<boolean>;
  close(): void;
  destroy(): void;
}

/**
 * A preset dictionary for the per-message codecs, built from what `router`
 * declares — field names from signatures and schemas, every `unit/method`
 * target and `unit/event` name, the packet skeletons — least to most
 * frequent, at most `limit` bytes (32 KiB, what zlib looks at), the front
 * cut past it. Deterministic for a router definition, so a fleet agrees on
 * the id `dictionaryCompressor` derives. Browser-safe.
 */
export declare function buildDictionary(
  router: { introspect(units?: unknown, options?: object): object },
  options?: { limit?: number },
): Uint8Array;
