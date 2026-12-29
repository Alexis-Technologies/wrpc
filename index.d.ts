import { IncomingMessage, Server as HttpServer, ServerResponse } from 'node:http';
import type { Connection } from './src/websocket/ws.js';
import type { Engine, EngineConnectionSource, WrpcSocket, EngineAttachOptions } from './src/engine/index.js';
import type { Backplane } from './src/scaling/index.js';
import type { EnvelopeEncryptionOptions, ServerEncryptionOptions } from './src/encryption/index.js';
import type {
  AuthGate,
  Broadcast,
  ClusterHandlerAuth,
  Principal,
  Client,
  ClientMeta,
  Context,
  ErrorOptions,
  EventName,
  Procedure,
  RoomRegistry,
  Router,
  RouterHooks,
  SessionManager,
  ServerAuth,
  SessionsOptions,
  SettingsLevel,
  QueueLevel,
  SerializedPayload,
  procedure,
  Validator,
} from './src/rpc.js';
import {
  Emitter,
  WrpcError,
  WrpcReadable,
  WrpcWritable,
  WrpcLogger,
  WrpcLogWriter,
  WrpcTelemetry,
  WrpcTelemetryOptions,
  DefinedHooks,
  WrpcCodec,
  WrpcNegotiatedCodec,
  WrpcConnectionCodec,
  WrpcCodecCarrier,
  CompressionOptions,
  Compressor,
} from './src/client.js';

// The browser-safe half of the surface lives in src/client.d.ts (which is
// what the `browser` types condition serves); the engine-agnostic server core
// (routers, sessions, rooms, Client, Context) in src/rpc.d.ts, shared with the
// WebRTC peer types; this file is both plus the Node server.
export * from './src/client.js';
export * from './src/rpc.js';

/**
 * The dictionary codec (raw deflate through node:zlib with a preset
 * dictionary), for `compression: { codec }` on any Node↔Node carrier. Its
 * `id` carries the dictionary's hash: two ends compress against the same
 * bytes or, when their routers differ, not at all. `threshold` defaults to
 * 64 B — with the history preloaded, small messages are what it is for.
 * `async` (`true` or `{ threshold }`, 256 KiB) hands a message that large
 * to zlib's threadpool and answers a promise for it — for the WebTransport
 * and WebRTC carriers; the Node↔Node ones refuse a codec that declares it.
 * A browser needs the pure-JS codec of `@alexify/wrpc/deflate` instead.
 */
export declare function dictionaryCompressor(
  dictionary: Uint8Array | string,
  options?: { level?: number; threshold?: number; async?: boolean | { threshold?: number } },
): Compressor & { readonly dictionary: Uint8Array; readonly async: number | null };

/** What every platform-codec factory takes beside its level. */
export interface PlatformCodecOptions {
  /** The byte size under which a message goes plain (1 KiB). */
  threshold?: number;
  /** Hand an encode of this many bytes (256 KiB) to zlib's threadpool — WebTransport and WebRTC only. */
  async?: boolean | { threshold?: number };
}
/**
 * The platform codecs with their knobs out (Node only) — for another level
 * than `codec: '<name>'` takes. An id names the format, never the level, so
 * two ends on different levels still negotiate. Defaults are measured
 * (`bench/algorithms.js`): deflate 3, Brotli quality 4, zstd 1.
 */
export declare function deflateCompressor(
  options?: PlatformCodecOptions & { /** zlib level, -1..9 (3). */ level?: number },
): Compressor & { readonly async: number | null };
/** Brotli. zlib's own default quality, 11, costs milliseconds a message — hence 4. */
export declare function brotliCompressor(
  options?: PlatformCodecOptions & { /** 0..11 (4). */ quality?: number },
): Compressor & { readonly async: number | null };
/** Zstandard. Throws a TypeError where node:zlib has none (before Node 22.15 / 23.8). */
export declare function zstdCompressor(
  options?: PlatformCodecOptions & { /** 1..22 (1). */ level?: number },
): Compressor & { readonly async: number | null };

// ---------------------------------------------------------------------------
// The ws handshake

/** What a peer declared on an upgrade request, merged the way `attachSocket` merges it. */
export interface DeclaredHandshake {
  /**
   * The header bag a procedure will see: the declared names (kebab-cased,
   * reserved names dropped) UNDER the observed ones, with wrpc's carrier
   * tokens taken out of `sec-websocket-protocol`.
   */
  headers: Record<string, string | Array<string> | undefined>;
  /** The sanitized connection-metadata bag; empty when nothing was declared. */
  meta: Readonly<Record<string, unknown>>;
  /** The names in `headers` that came from the declaration and stand (not shadowed by an observed header). */
  declared: ReadonlyArray<string>;
}

/**
 * Reads the declared `headers`/`meta` of an upgrade request from whichever
 * carrier the client used — real headers (a Node client), the `wrpc.h.` /
 * `wrpc.m.` subprotocol offers (a browser), or the `wrpc_h` / `wrpc_meta`
 * query (`carrier: 'query'`, WebTransport). For a `verifyClient` gate, which
 * runs before any `Client` exists; PEER-CONTROLLED, exactly like the result
 * on `context.meta`. Malformed or oversize input is refused, never thrown.
 */
export declare function readHandshake(
  req: { headers?: Record<string, string | Array<string> | undefined>; url?: string },
  options?: {
    metaMaxBytes?: number;
    log?: { warn(record: Record<string, unknown>): void };
    declaredHeaders?: ReadonlyArray<string> | null;
  },
): DeclaredHandshake;

// ---------------------------------------------------------------------------
// Cluster

/** Narrows a cluster operation: one room, or every persistent client. */
export interface ClusterSelector {
  room?: string;
}

/** What fetchClients answers, one per matching client, cluster-wide. */
export interface ClientDescriptor {
  id: string;
  /** The instance holding the connection. */
  instance: string;
  rooms: Array<string>;
  /** The application's `client.data` bag. */
  data: Record<string, unknown>;
  /** 'ws' | 'sse' | 'event'. */
  transport: string;
  /** Whether the client currently carries a session. */
  session: boolean;
}

export interface ClusterOptions {
  /**
   * How often the corrective presence DIGEST is published; default 5000.
   * Raising it also delays eviction (presenceTimeout defaults to 3× it).
   */
  presenceInterval?: number;
  /** Silence after which a node is evicted; default 3× presenceInterval. */
  presenceTimeout?: number;
  /** Backstop for cluster requests (fetchClients, ask); default 2000. */
  requestTimeout?: number;
  /**
   * Which rooms replicate through presence: an array, predicate or RegExp.
   * Excluding high-cardinality families (the per-user `user:<id>` pattern)
   * keeps their deltas and digests off the wire entirely. Default: all.
   */
  rooms?: Array<string> | ((room: string) => boolean) | RegExp;
  /**
   * Per-node ceiling on one fetchClients reply; a node over it answers its
   * first `maxFetch` descriptors and the result carries `truncated: true`.
   * `0` disables. Default 1000.
   */
  maxFetch?: number;
  /**
   * Opt-in HMAC-SHA256 envelope authentication: with the same secret on
   * every node, an unsigned or mis-signed cluster message is dropped and
   * logged — "can publish on the broker" stops being "can command every
   * node". Room events travel unsigned; ACL the broker for those. A signed
   * envelope also carries the sender's counter, channel and clock, so a
   * copy replayed later or moved to another channel is refused too (see
   * `replay`). Not empty: a value that is no secret is a `ConfigError`.
   */
  secret?: string;
  /**
   * Who a node-to-node ask runs as on the node that answers it: 'node' (the
   * default) trusts the asking node; 'principal' checks the caller it asks
   * for (`cluster.ask(name, data, { as })`) by that node's auth gate. Needs
   * `secret`: an unsigned principal is anyone's to claim. A responder may
   * say otherwise (`respond(name, handler, { auth: { identity } })`).
   */
  identity?: 'node' | 'principal';
  /**
   * What a node under `secret` does with a signed envelope that carries no
   * counter — the one a 1.x node sends. `'strict'` (the default) refuses
   * it, logged as `cluster.replay`; `'accept'` lets it through for the
   * length of a rolling upgrade from 1.x and still checks every envelope
   * that does carry one. Anything else is a `TypeError`.
   */
  replay?: 'strict' | 'accept';
  /**
   * How far a signed envelope's clock may sit from this node's, in ms, both
   * ways — default 30000. It bounds what a node that was not listening can
   * be replayed, so the nodes of a cluster keep their clocks within it.
   */
  maxSkew?: number;
  /**
   * Compresses the cluster envelopes this node publishes, after signing —
   * the same marker, rollout rule and synchronous-codec requirement as
   * `rooms.compression`; an unreadable envelope logs `cluster.encoded`.
   */
  compression?: boolean | CompressionOptions;
  /** The largest inflated envelope accepted (default 16 MiB). */
  maxMessage?: number;
  /**
   * @experimental (`@alexify/wrpc/encryption`, whole — may change in a minor.)
   * Seals the cluster envelopes — presence, commands, `sendTo` payloads
   * (bytes included),
   * asks, `fetchClients` replies — under a shared keyring, after signing
   * and compression (`@alexify/wrpc/encryption`). `secret` authenticates a
   * node; this hides what it says, and refuses a plaintext command too.
   * Same rollout and log events as `rooms.encryption`, prefixed `cluster.`.
   */
  encryption?: EnvelopeEncryptionOptions | false | null;
}

export interface RoomsOptions {
  /**
   * The producer-restart marker every backplane envelope carries, so a
   * receiver can tell "this instance restarted, its sequence began again"
   * from a real gap. Random per boot by default, which is what you want
   * unless a deployment pins it deliberately across restarts.
   */
  epoch?: string;
  /**
   * How long an emptied room's backplane channel stays subscribed, in ms —
   * the grace window that absorbs reconnect churn for single-member rooms
   * and keeps the between-subscriptions loss window shut for the common
   * bounce. Default 5000; `0` unsubscribes immediately.
   */
  linger?: number;
  /**
   * How many channels' publish counters (the `seq` of loss detection) this
   * instance keeps, in two generations — at most twice this many, not every
   * room name it ever published to. A channel evicted and published to
   * again starts a new count under a suffixed epoch (`<epoch>.<n>`), which
   * a receiver reads as a restart, never as a gap. Default 16384.
   */
  maxTracked?: number;
  /**
   * Compresses every room envelope this instance publishes past the
   * threshold (src/compression), off by default. A string carrier, so a
   * compressed envelope rides as base64 under a `wrpc-enc:<id>:` marker —
   * and there is no negotiation: an instance without the option drops such
   * an envelope and logs `backplane.encoded`. Roll it out in two steps
   * (deploy the version, then turn it on). The codec must be synchronous.
   */
  compression?: boolean | CompressionOptions;
  /** The largest inflated envelope accepted (default 16 MiB). */
  maxMessage?: number;
  /**
   * @experimental (`@alexify/wrpc/encryption`, whole — may change in a minor.)
   * Seals every room envelope this instance publishes under a shared
   * keyring (`@alexify/wrpc/encryption`), after compression: the backplane
   * carries `wrpc-sealed:<kid>:<base64>` and its operator reads nothing —
   * not the payload, not the event name, not the room list (the CHANNEL
   * name still names the room). Off by default; a three-deploy rollout. An
   * envelope that does not open is dropped and logged `backplane.open`
   * (unknown kid, another key, a moved or replayed envelope), plaintext
   * where none is accepted `backplane.unsealed`, and an instance without
   * the keys logs `backplane.sealed`.
   */
  encryption?: EnvelopeEncryptionOptions | false | null;
}

export interface ClusterAskResult {
  /** One answer per node that had a responder. */
  answers: Array<unknown>;
  /** Per-node failures (no responder, responder threw). */
  errors: Array<string>;
  /** True when a node never answered inside the timeout. */
  incomplete: boolean;
}

/**
 * Presence, introspection and node-to-node messaging across every instance
 * sharing a backplane. Always present on an RpcServer: without a backplane
 * every operation degrades to its local half, so application code never
 * branches on the deployment.
 *
 * Presence is replicated — deltas plus corrective snapshots — so `count()`
 * and `presence()` are local reads with no network round-trip.
 */
export declare class Cluster extends Emitter {
  readonly instanceId: string;
  /** The boot marker distinguishing a restart from a live node. */
  readonly epoch: string;
  /** False without a backplane: every operation is local-only. */
  readonly connected: boolean;
  /**
   * False while a channel subscribe is failing and being retried: the node
   * can publish but cannot hear. 'degraded'/'recovered' fire on the
   * transitions — wire them to a readiness probe. They also fire, with
   * `{ instance, reason: 'skew', skew }` and `{ instance }`, for a node whose
   * clock is outside `maxSkew`: refused three times in a row, then heard.
   */
  readonly healthy: boolean;
  /** Cluster-wide membership of `room`: a local sum, no network. */
  count(room: string): number;
  /** Per-instance breakdown of `room`; zero-count instances are omitted. */
  presence(room: string): { total: number; instances: Record<string, number> };
  /** Ids of the live instances, this one first. */
  instances(): Array<string>;
  /**
   * Descriptors of matching clients across the cluster. Resolves early the
   * moment every live node answered; on timeout the partial array carries a
   * non-enumerable `incomplete: true`.
   */
  fetchClients(
    sel?: ClusterSelector,
    options?: { timeout?: number },
  ): Promise<Array<ClientDescriptor> & { incomplete?: boolean; truncated?: boolean }>;
  /**
   * `target` is a client id (addressed: ONE instance hears it) or a
   * selector (`{ room }` / `{}`: applied on every instance). Commands are
   * fire-and-forget with the backplane's at-most-once delivery.
   */
  join(target: string | ClusterSelector, ...rooms: Array<string>): void;
  leave(target: string | ClusterSelector, ...rooms: Array<string>): void;
  disconnect(target: string | ClusterSelector): void;
  /**
   * Ends sessions on every instance, this one too: `{ token }` names a
   * token's SHA-256 (base64url) — never the token — and `{ subject, except }`
   * a principal id, but the session of the token hash `except` names. What
   * `RpcServer#revoke` and a logout under the per-call auth gate send.
   * `reason: 'expired'` is a token that was renewed, `done` the second word:
   * the rows are gone.
   */
  revoke(spec: { token?: string; subject?: string; except?: string; reason?: 'expired'; done?: boolean }): void;
  /**
   * Asks every instance — this one too — about a subject's identities now
   * (`RpcServer#recheck`); settles with how many THIS instance asked about.
   * Fire-and-forget for the others; an instance older than 4.0 ignores it.
   */
  recheck(spec: { subject: string }): Promise<number>;
  /**
   * One event to ONE client by id — an addressed command, so only the
   * instance its id names hears it. `room` narrows delivery to a client
   * still in that room. Fire-and-forget, at-most-once.
   */
  send(clientId: string, name: string, data?: unknown, options?: { room?: string }): void;
  /** Fire-and-forget to every OTHER node's `cluster.on(name, ...)`. */
  sendEvent(name: string, data?: unknown): void;
  /** The LOCAL Emitter emit — remote nodes are reached by sendEvent. */
  emit(name: EventName, data?: unknown): Promise<void>;
  /**
   * Asks every other node and collects their answers — each node answers
   * through its `cluster.respond(name, fn)` responder, or contributes an
   * error when it has none.
   *
   * `as`: the caller this node asks for — a principal (a JSON object of at
   * most 4096 characters) or the Context of a call (its `principal`) — read
   * by a responder whose identity is 'principal'; a 401 or 403 there comes
   * back in `errors` as `'<code> <reason>'`.
   */
  ask(
    name: string,
    data?: unknown,
    options?: { timeout?: number; as?: Principal | { principal: Principal | null; client: unknown } | null },
  ): Promise<ClusterAskResult>;
  /**
   * One responder per name; a duplicate registration throws.
   *
   * `auth`: the handler's level of the auth policy — `identity: 'principal'`
   * checks the principal an ask carries by this server's gate (`authorize`,
   * `authz`) before the handler runs, and hands it over; 'node' (the
   * cluster's default) trusts the asking node, as 3.1 did, and so does
   * `auth: false`.
   *
   * `schema`: `data` holds what an ask brings — checked behind
   * `preAuthorize` and before `authorize`, whoever the ask runs as; what the
   * check answers is what the handler gets — and `returns` what the handler
   * answers. Each is a validator, or a JSON Schema for the server's
   * `validatorCompiler`; one nobody can compile is a ConfigError here. In
   * `errors` a wrong ask is `'400 …'`, a wrong answer `'500 Invalid answer'`.
   *
   * `state` is what an `authorize` left on its `context.state`.
   */
  respond(
    name: string,
    handler: (
      data: any,
      from: string,
      info: { principal: Principal | null; state: Record<string, unknown> },
    ) => unknown,
    options?: { auth?: ClusterHandlerAuth; schema?: { data?: Validator | object; returns?: Validator | object } },
  ): void;
  unrespond(name: string): boolean;
}

// ---------------------------------------------------------------------------
// Server core

export interface CorsOptions {
  /**
   * The origin allowlist: one origin, an array of them, or a predicate.
   * Compared whole. It is `origins` — a `cors.origin` key is refused with a
   * TypeError, and any other key this interface does not name is a
   * `cors.option` warning: read by nothing, it would leave the allowlist
   * empty.
   */
  origins?: string | Array<string> | ((origin: string) => boolean);
  credentials?: boolean;
  /**
   * `Access-Control-Allow-Headers`. Replaces the default,
   * `'Content-Type, x-wrpc-channel, last-event-id, x-wrpc-meta'` — none of
   * the last three is CORS-safelisted, so dropping `x-wrpc-channel` or
   * `last-event-id` disables cross-origin SSE, and dropping `x-wrpc-meta`
   * disables cross-origin connection metadata.
   *
   * An array is joined with `', '` — the same value, spelled as a list.
   */
  headers?: string | Array<string>;
  /**
   * Meta keys a cross-origin client may send as per-key
   * `x-wrpc-meta-<key>` headers (the client's `metaFormat: 'prefixed'`).
   * CORS has no wildcard for header names, so each key must be named;
   * `['userId']` grants `x-wrpc-meta-user-id`, kebab-normalized to match
   * what the client actually sends. Appended to `headers`, never replacing
   * it. Unnecessary with the default `metaFormat: 'json'`, which sends the
   * one already-allowed `x-wrpc-meta` header whatever the keys are.
   */
  metaHeaders?: Array<string>;
  /** `Access-Control-Allow-Methods`; default `'POST, GET, OPTIONS'`. */
  methods?: string;
}

/** Abstract HTTP call description consumed by RpcServer.handleHttpCall. */
export interface HttpCall {
  method: string;
  url: string;
  headers: Record<string, string | undefined>;
  /** The body's text or bytes — or the value a host that parses JSON made of it. */
  body?: string | Buffer | object | null;
  /**
   * What a `body` the host parsed arrived as, for a `preParsing` hook to
   * read. The call works with `body`: the application may have changed it.
   */
  raw?: string | Buffer | null;
  /** The host framework's request (`context.request`). */
  hostRequest?: import('./src/rpc.js').HostRequest | null;
  remoteAddress?: string;
  respond(response: { status: number; headers: Record<string, string | number | Array<string>>; body?: Buffer }): void;
  /**
   * Registers a listener for a request that ends without a response, so
   * the core can evict its client. Adapters should wire it to their
   * request/response close signal.
   */
  onAbort?(listener: () => void): void;
  /**
   * Keeps the response open and writes into it, instead of answering with a
   * body. This is what SSE rides on; a host that cannot stream simply omits
   * it and the events endpoint answers 501.
   */
  stream?(response: {
    status: number;
    headers: Record<string, string | number | Array<string>>;
  }): import('./src/sse/index.js').SseWriter | null;
}

// ---------------------------------------------------------------------------
// Logging

export interface RpcServerOptions extends Omit<SettingsLevel, 'codec'>, QueueLevel {
  router: Router;
  /**
   * The host's hooks: in front of every router's, unit's and procedure's,
   * the system router's (`system/introspect`) included. The phases, or
   * `defineHooks()` of them (`@alexify/wrpc/hooks`), which a client takes too.
   */
  hooks?: RouterHooks | DefinedHooks<RouterHooks>;
  sessions?: SessionsOptions;
  cors?: CorsOptions | null;
  /** Default '/api'; '' serves from the root. */
  basePath?: string;
  /** Defaults to the global console; `false` silences the server. */
  logger?: WrpcLogger | boolean;
  /** Off unless a tracer, a meter, or the OTel api module is supplied. */
  telemetry?: WrpcTelemetry | WrpcTelemetryOptions | null;
  /**
   * Carries room events between instances. Optional: without one, rooms
   * work identically inside a single instance.
   */
  backplane?: Backplane | null;
  /**
   * Identifies this instance on the backplane; minted by `generateId` when
   * omitted. Must not contain '.' — it prefixes every client id
   * (`<instanceId>.<id>`), and a `generateId` that returns one is refused
   * by the same rule.
   */
  instanceId?: string;
  /**
   * Every id this server mints: the `instanceId` above, client ids, context
   * uuids, server-side stream ids, synthetic REST packet ids, SSE channel
   * ids and the cluster's boot epoch. uuid v4 unless the app brings its own
   * (cuid/ulid/a test counter). Correlation ids, not secrets — a session
   * token has its own generator, `sessions.generateToken`.
   *
   * Validated once at construction: it must be a function answering a
   * non-empty string of at most 255 characters (the binary chunk header's
   * own limit). The check consumes one id, which becomes the `instanceId`
   * rather than being discarded. A bad value is a TypeError at construction
   * (1.x reported it through the logger and fell back to uuid v4).
   */
  generateId?: () => string;
  /**
   * system/introspect exposure: `true` (default) mounts it public,
   * `'session'` gates it behind a session, `false` leaves the API surface
   * unadvertised. A router defining its own introspect always wins.
   */
  introspection?:
    | boolean
    | 'session'
    | { access?: boolean | 'session'; schemas?: boolean; authz?: boolean; snapshots?: boolean };
  /**
   * The server's level of the per-call auth policy: identity (401 with a
   * reason) and rights (403) on every call, subscribe and inbound event.
   * Without it, and without `auth` on any router level, a session is
   * checked the way 3.1 did (403 / 503).
   */
  auth?: ServerAuth | boolean;
  /** Packets accepted in one batch frame; default 128. */
  maxBatch?: number;
  /** Concurrent subscriptions per client; default 256. */
  maxSubscriptions?: number;
  /** In-flight calls per client; past it a call answers 429. Default 1000. */
  maxCalls?: number;
  /** Binary streams a peer may hold open on one connection; past it a `stream` packet answers 429. Default 256. */
  maxStreams?: number;
  /**
   * Binary streams this server may have open towards one connection at once
   * — the ones a handler opens with `createStream()`. Past it
   * `createStream()` throws a `WrpcError` of `429`, which is what the call
   * that asked for one stream too many is answered. A stream counts while
   * it is open: until its `end()`, its `terminate()`, its receiver's word or
   * the connection's close. Default 256; `Infinity` lifts it.
   */
  maxOutboundStreams?: number;
  /**
   * Bytes the streams of one connection may hold: what no handler reads yet
   * (a readable holds everything until it has a reader) and what handlers
   * that read are behind by. The stream nobody reads whose chunk goes past
   * it fails and is answered 413; a stream being read is held back instead,
   * where its carrier can do that. Default 64 MiB; `Infinity` lifts it.
   */
  maxStreamBuffer?: number;
  /**
   * Milliseconds a stream a peer announced may go without a reader and
   * without a byte before it is failed with `408` and forgotten: an upload
   * whose call was refused before its handler read it gives its bytes and
   * its slot back, instead of holding them for the life of the connection.
   * Swept on a timer of that period, so a stream goes between one and two
   * of them. Default 30000; `Infinity` turns it off. The same sweep ends a
   * stream whose reader takes nothing of what waits for it while its sender
   * is held back, and — after two whole periods of silence — a stream this
   * server sends to a receiver that holds it back, both with `408`.
   */
  streamIdleTimeout?: number;
  /**
   * Milliseconds a stream this server sends may stand at ONE limit of its
   * receiver's before it is stopped with `408`: a receiver that repeats its
   * limit is alive, and one that repeats the same limit holds a handler's
   * producer for as long as it likes. Looked at on the sweeps of
   * `streamIdleTimeout`. Default 300000; `Infinity` turns it off.
   */
  streamHoldTimeout?: number;
  /**
   * Milliseconds the observers of a failure — its `onTimeout` and `onError`
   * hooks, all of them together — may hold its answer up; the answer leaves
   * then, and the hook works on (`hook.stalled`). Default 1000; 0 waits for
   * none, `Infinity` for as long as they take.
   */
  observerTimeout?: number;
  /**
   * Bytes of the args of calls that are over which the watches
   * (`context.watch()`) and rooms (`context.join()`) they left may keep, per
   * connection: a policy that asks a right asks it again with them. Past it the
   * next one is a `429`. Default 1 MiB; `Infinity` counts nothing.
   */
  maxHeldArgs?: number;
  /**
   * How the events of one connection wait for the hooks of the ones before
   * them: `'all'` (default), `'event'`, `'none'` or a function that answers
   * the queue's key — or `{ in, limit, drop }`. Only events that pass hooks
   * wait, and only until the one before them has started.
   */
  eventOrder?: import('./src/rpc.js').InboundEventOrder;
  /**
   * Whether RPC is on: asked per message and per request where it is a
   * function. Off, packets, `/unit/method` calls and new connections are
   * answered 503 and a live connection is closed (1013) at its next
   * message, so a client with `transport: ['ws', 'http']` moves to the
   * declared REST routes, which answer either way. Default true.
   */
  acceptRpc?: boolean | (() => boolean);
  /**
   * The threads that run the procedures with `worker`: `createWorkers()` of
   * `@alexify/wrpc/worker`, or `host.workers` in a thread. A router with
   * such a procedure is refused without them.
   * @experimental
   */
  workers?: import('./src/rpc.js').ProcedureWorkers | null;
  /** SSE channel options, or `false` to remove the events endpoint. */
  sse?: import('./src/sse/index.js').SseOptions | false;
  /**
   * The HTTP side's own options: `compression`, off by default, and `hsts` —
   * the `Strict-Transport-Security` value every HTTP answer carries
   * (`max-age=31536000` by default, for the answering host alone), or
   * `false` to send none. `includeSubDomains` and `preload` are the domain
   * owner's to add.
   */
  http?: { compression?: boolean | HttpCompressionOptions; hsts?: string | false };
  /**
   * Accept per-message compressed frames from a Node WebSocket client that
   * negotiated them (its own `compression` option, agreed over the first
   * ping/pong) — the direction permessage-deflate cannot cover, since
   * Node's built-in WebSocket only inflates. Off by default; a browser
   * client is untouched. The codec must answer synchronously.
   */
  compression?: boolean | CompressionOptions;
  /** The largest inflated client frame accepted on a socket (default 16 MiB). */
  maxMessage?: number;
  /**
   * @experimental Session encryption of the persistent connections
   * (`@alexify/wrpc/encryption`): a Noise handshake, then every frame
   * sealed; `required` refuses plaintext on every transport. Off by default.
   */
  encryption?: ServerEncryptionOptions | false | null;
  /**
   * Binary attachments: raw bytes (typed arrays, ArrayBuffers) anywhere in
   * a packet's args, result, data or error details travel as bytes in one
   * binary frame, and arrive as Uint8Arrays — instead of the plain objects
   * JSON makes of them — to every peer that negotiated protocol revision 2
   * (protocol.md#versioning); a 1.0 client is sent JSON. On by default;
   * `false` makes this server speak revision 1 to everyone (`wrpc.v1`
   * selected, `wrpc-version: 1` answered). Off by itself under a packet
   * `codec`, which owns the wire. SSE refuses them explicitly (501/415).
   */
  attachments?: boolean;
  /**
   * Presence/request tuning for the cluster layer, or `false` to opt out:
   * presence, commands and asks then degrade to their local halves while
   * the rooms backplane keeps working.
   */
  cluster?: ClusterOptions | false;
  /** Rooms-backplane tuning (see the scaling guide). */
  rooms?: RoomsOptions;
  /**
   * Pluggable query-string codec (qs and friends) for REST-mode requests.
   * The injected parser takes over prototype-pollution responsibility.
   */
  querystring?: { parse(text: string): Record<string, unknown>; stringify?(query: object): string };
  /**
   * Pluggable wire codec for wrpc packets (ws, packet-mode HTTP, SSE data,
   * worker ports). Text-only: encode must produce single-line text. REST
   * mode, SSE control frames and binary chunks stay outside it. Or a codec
   * both ends negotiate per connection (`protoarrayCodec()` of
   * `@alexify/wrpc/protoarray`), which leaves JSON to a peer that offers none.
   */
  codec?: WrpcCodec | WrpcNegotiatedCodec;
  /**
   * Cap on peer-declared metadata, measured on the ENCODED input: the ws
   * handshake carriers (the `wrpc.h.` + `wrpc.m.` subprotocol offers share
   * ONE budget; the connect-URL query is measured whole), the `x-wrpc-meta`
   * header and the per-packet `meta` field. Over the cap the label is
   * refused (a warn is logged), never the connection. Default 2048.
   */
  metaMaxBytes?: number;
  /**
   * Opt-in allowlist of the header names a ws handshake may DECLARE (the
   * subprotocol token or query carriers), beside the deny list that always
   * applies — `['authorization']` for a deployment whose handlers read
   * nothing else from a declaration. `cookie` is never declarable. Default
   * null: everything the deny list allows.
   */
  declaredHeaders?: ReadonlyArray<string> | null;
}

// The codec types (WrpcCodec, WrpcPacketCodec, WrpcRestCodec) and the
// isCodec predicate live in src/client.d.ts — the client accepts the same
// shape — and arrive here through the `export *`. One declaration: the
// browser and node entries used to present DIFFERENT signatures for the
// same runtime function.

export declare class RpcServer extends Emitter {
  readonly router: Router;
  /** The per-call auth gate, or null where none runs. */
  readonly authGate: AuthGate | null;
  readonly sessions: SessionManager;
  readonly rooms: RoomRegistry;
  readonly instanceId: string;
  readonly basePath: string;
  /** The injected codec option, verbatim; null without one. */
  readonly codec: WrpcCodec | WrpcNegotiatedCodec | null;
  /** The negotiated packet codec, or null. */
  readonly negotiatedCodec: WrpcNegotiatedCodec | null;
  /**
   * The subprotocol a WebSocket upgrade is answered with, from the offer: a
   * codec token this server's codec picks, else the newest revision offered.
   */
  selectProtocol(offered: ReadonlyArray<string>): string;
  /**
   * The token this server's negotiated codec picks from what a client
   * offered on `carrier` — a list, or the comma-joined text a header or a
   * query carries — or null for JSON: no such codec, a server that speaks
   * revision 1 (`attachments: false`), nothing in common. The one place
   * every carrier asks.
   */
  selectCodec(offered: unknown, carrier: WrpcCodecCarrier): string | null;
  /**
   * The codec of a connection that agreed on `token`, or null for JSON (a
   * token this server does not speak is logged as `codec.refused`).
   * `stateless`: the one codec every request of a request/response carrier
   * shares — it agrees on no payload.
   */
  openCodec(token: string, carrier: WrpcCodecCarrier, stateless?: boolean): WrpcConnectionCodec | null;
  /** The indices of a client's typed-payload offer this connection types (protocol.md#typed-payloads). */
  agreePayloads(client: Client, offer: unknown): ReadonlyArray<number>;
  /** Where the SSE stream lives: `${basePath}/events`. */
  readonly eventsPath: string;
  /** The SSE channel registry, or null when `sse: false`. */
  readonly sse: import('./src/sse/index.js').SseChannels | null;
  readonly clients: Set<Client>;
  /**
   * Ends sessions here and (under `auth.revocation: 'broadcast'`, the
   * default) on every instance: `{ token }`, or `{ subject, except? }` —
   * every session whose principal `id` is `subject` but the one of the token
   * `except`. A live connection of an ended session is answered `401
   * revoked` from its next call, and its feeds end. The rows are deleted
   * too, a subject's only by a store with `deleteBySubject`: `rows` is how
   * many went, and null when the store cannot say — whoever holds a token
   * whose row stayed gets in again at the next request or reconnect.
   */
  revoke(spec: { token: string } | { subject: string; except?: string }): Promise<{ rows: number | null }>;
  /**
   * Asks about every identity of `subject` now — here and, under
   * `auth.revocation: 'broadcast'`, on every instance — rather than at its
   * next `revalidate` (`0` included): its session rows are read again and
   * every feed and watch it admitted takes its admission at once. A right
   * taken away ends them with a 403; a changed role is the principal from
   * here on and a watch's `onAdmitted` hears it. No session ends for it, and
   * a store that fails ends nothing; a look that says nothing (a function
   * that threw or hung, a 408, a 429, a 5xx) is asked again, and ends 403
   * after the third. Settles within five seconds whatever hangs. `checked`:
   * the identities this instance asked about. The command is said once.
   */
  recheck(spec: { subject: string }): Promise<{ checked: number }>;
  /**
   * What `Client#finalizeSession` tells its host of a logout, and a renewed
   * token (`'expired'`) with it: every other holder of that token — that
   * token only — ends, on every instance under `revocation: 'broadcast'`.
   * Said again with `done` once its row is gone. False without a gate.
   */
  sessionFinalized(token: string, reason?: 'revoked' | 'expired', done?: boolean): boolean;
  /**
   * A REST call whose route its host matched itself (the fastify adapter's
   * native routes): the host owns the listener, the routing and the reading
   * of the body, and the call runs the lifecycle it runs everywhere —
   * answered through `call.respond`, or `given.fail` for an error a host
   * formats itself. @experimental
   */
  handleRoute(
    call: HttpCall,
    route: { unitKey: string; methodName: string; proc: Procedure; http: import('./src/rpc.js').HttpRoute },
    given: {
      params: Record<string, string>;
      query: Record<string, any>;
      /** The bytes or text that arrived — a value the host parsed, and by what — or both: the value is the body then. */
      body:
        | { raw: string | Uint8Array | null; refused?: unknown }
        | { value: unknown; format: 'json' | 'parsed'; raw?: string | Uint8Array };
      source?: unknown;
      router?: object;
      fail?: (error: unknown, code: number) => void;
    },
  ): Promise<void>;
  /** Whether RPC is on (`acceptRpc`). */
  readonly acceptsRpc: boolean;
  /** The `cors` it was built with. An adapter given this core as `rpc` keeps its origins on the WebSocket upgrade. */
  readonly cors: CorsOptions | null;
  /**
   * The seams of a host framework with requests of its own — the fastify
   * plugin sets both, null elsewhere. `viewRequest`: what `context.request`
   * shows of the host's request a call came with. `handshake`: a handshake
   * that is no request of the host's (a WebTransport session) run through
   * its hooks — `{ hostRequest }`, or the status it is refused with.
   * @experimental
   */
  viewRequest:
    | ((
        request: unknown,
        call: { shared: boolean; credential: unknown; args(): unknown; mapped: boolean },
      ) => import('./src/rpc.js').HostRequest)
    | null;
  handshake:
    | ((info: {
        headers: Record<string, string>;
        url: string;
        remoteAddress: string;
        kind: string;
      }) => Promise<{ hostRequest: unknown } | { hostRequest?: undefined; status: number; reason: string }>)
    | null;
  /**
   * Set by whoever runs several servers behind one port: `opened` and
   * `closed` hear of this one's event streams by their ids, and `forward` has
   * another one answer a POST for a stream of its own — false where nobody
   * holds it. A group of worker threads sets it for the server it runs.
   * @experimental
   */
  streamHost: {
    opened(id: string): void;
    closed(id: string): void;
    forward(id: string, call: unknown): Promise<boolean>;
  } | null;
  /**
   * A handshake's headers as a host's own hooks are to read them: what the
   * client declared beside what arrived, and a page's Bearer offer as the
   * `authorization` it stands for. @experimental
   */
  handshakeHeaders(headers: Record<string, string | undefined>, url?: string): Record<string, string>;
  /** Cluster-wide presence, introspection and node-to-node messaging. */
  readonly cluster: Cluster;
  constructor(options: RpcServerOptions);
  /** The local client with this id; undefined when not on this instance. */
  getClient(id: string): Client | undefined;
  /**
   * One event to one client by id, here or on the instance its id names
   * (via the cluster). `room` narrows delivery to a client still in that
   * room. True when delivered locally or handed to the backplane; false
   * when known undeliverable. Bytes in `data` reach a foreign id as bytes
   * — a binary envelope, as a room event's do.
   */
  sendTo(clientId: string, name: string, data?: unknown, options?: { room?: string }): boolean;
  /** Everyone in any of `rooms`, each client once; with no rooms, nobody. */
  to(...rooms: Array<string>): Broadcast;
  /** Everyone connected, minus `clients`. */
  except(...clients: Array<Client>): Broadcast;
  /** Everyone connected; returns the number of LOCAL recipients. */
  broadcast(name: string, data?: unknown): number;
  /**
   * `meta` is the handshake as the host saw it: `url` carries the declared
   * `wrpc_h`/`wrpc_meta` query, `kind` names the wire for logs and metrics
   * when the socket is not a WebSocket (`'wt'` from `@alexify/wrpc/wt`).
   */
  attachSocket(
    socket: WrpcSocket | Connection,
    meta?: {
      headers?: Record<string, string | undefined>;
      url?: string;
      remoteAddress?: string;
      kind?: string;
      /** The host framework's request of the handshake (`context.request`). */
      hostRequest?: import('./src/rpc.js').HostRequest | null;
    },
  ): Client;
  /**
   * Speaks the protocol over a `MessagePort`. `meta` is what a consumer
   * took from the page's `wrpc:connect` message, if it hands it over:
   * `headers` (declared) — plus `v`, the protocol revision the page speaks,
   * for a consumer that knows it some other way: a wrpc page's `wrpc:connect`
   * carries no `v`. Without it the port starts at revision 1 and the page
   * names its own on its first ping (protocol.md#versioning).
   */
  attachPort(
    port: MessagePort,
    meta?: {
      headers?: Record<string, string | undefined>;
      v?: number;
      hostRequest?: import('./src/rpc.js').HostRequest | null;
    } | null,
  ): Client;
  /**
   * Any persistent transport announcing its inbound traffic as 'packet'
   * (text) and 'chunk' (bytes) events — the seam a wire the core never heard
   * of plugs into (`attachChannel` in `@alexify/wrpc/webrtc` does). `meta` is
   * what the application observed about the connection, if anything.
   *
   * Identity, one of: `session` — a pseudo-session the host vouches for,
   * in place before the onConnect hooks run; `request` — what the peer
   * presented, restored through the configured token carrier (a bearer
   * token in a broker message's headers restores a real session).
   */
  attach(transport: InboundTransport, options?: AttachOptions): Client;
  /**
   * @experimental The public key bundle of the current `encryption` key —
   * what a client pins as `createEncryption({ serverKey })`. Safe to
   * publish; resolves null when encryption is off.
   */
  encryptionKey(): Promise<string | null>;
  handleHttpCall(call: HttpCall): Promise<void>;
  matchPath(pathname: string): { mode: 'packet' | 'rest'; rest?: string } | null;
  /**
   * The per-connection caps every attached client gets — a frozen copy.
   * `compression` is the socket-side per-message compression as normalized
   * (what a Node ws client may negotiate on ping/pong), or null when off;
   * `attachments` is whether binary attachments are on (`false` under
   * `attachments: false`, and under a packet `codec`, which owns the wire).
   */
  readonly limits: Readonly<{
    maxBatch: number;
    maxSubscriptions: number;
    maxCalls: number;
    maxStreams: number;
    maxOutboundStreams: number;
    maxStreamBuffer: number;
    streamIdleTimeout: number;
    streamHoldTimeout: number;
    observerTimeout: number;
    maxHeldArgs: number;
    compression: NormalizedCompression | null;
    attachments: boolean;
    eventOrder: Readonly<{
      in: import('./src/rpc.js').EventOrderMode;
      out: import('./src/rpc.js').EventOrderMode;
      limit: number;
      bytes: number;
      drop: 'new' | 'old';
    }>;
  }>;
  /**
   * @experimental Whether `encryption.required` is on: what a binding built
   * on `attach` (the broker consumers, a raw data channel) reads to vouch
   * for its transport, or refuse to attach, before a delivery arrives.
   */
  readonly encryptionRequired: boolean;
  /**
   * The newest protocol revision this server speaks (protocol.md#versioning):
   * 2, or 1 when it sends and reads no framed messages (`attachments: false`,
   * a packet codec). A shell composing its own engine narrows the WebSocket
   * negotiation to `protocols: ['wrpc.v1']` when this reads 1.
   */
  readonly revision: 1 | 2;
  /**
   * True while drain() runs: new calls are refused with 503. Draining is
   * announced once as a `'draining'` event, so a binding that pulls work
   * on its own (a broker consumer) stops fetching.
   */
  readonly draining: boolean;
  /**
   * False while a backplane channel subscribe is failing and being retried
   * (rooms or cluster): the node can publish but cannot HEAR — drain it
   * from rotation. Always true without a backplane.
   */
  readonly healthy: boolean;
  /**
   * The server telemetry writer, for whoever stands on the core from outside
   * (a broker binding counts its deliveries by it). @experimental — the
   * writer's shape may change in a minor.
   */
  readonly otel: unknown;
  /**
   * @experimental The same seam for a compression codec that threw on a
   * carrier attached from outside (a WebTransport session, a broker
   * binding): counted every time (`wrpc.compression.failures`) and logged
   * once per carrier, direction and codec as `compression.failed`.
   */
  readonly compressionFailed: (carrier: string, direction: 'encode' | 'decode', codec: string, error: unknown) => void;
  /**
   * The normalized log writer — not the `logger` that was passed in. For
   * hosts and attachers that need somewhere to report a failure which never
   * reaches a `Client`: a framework adapter, a WebTransport session.
   * Re-wrapping a writer is free, so passing this straight into another
   * component's `logger` option is the intended use.
   */
  readonly log: WrpcLogWriter;
  /**
   * The graceful half of a shutdown: refuse new calls (503) and wait up to
   * `timeout` ms for in-flight ones to settle. Subscriptions are not waited
   * for — a live feed has no natural end. Resolves early when idle.
   */
  drain(timeout?: number): Promise<void>;
  /** Emits `'close'` first, then tears every client, channel and binding down. */
  close(): Promise<void>;
}

export interface ServerOptions extends RpcServerOptions {
  host?: string;
  port?: number;
  /**
   * Shares the port with other listeners that say the same — of other
   * threads, or processes — and the kernel gives each connection to one of
   * them. Default false. Linux, Node.js 22.12 or later; elsewhere listening
   * fails. The built-in listener's.
   */
  reusePort?: boolean;
  protocol?: string;
  /**
   * Nagle's algorithm on the sockets of the built-in listener. Default false:
   * a small message leaves at once. With `true` the second of two waits for
   * the first one's ACK — about 40 ms on Linux.
   */
  nagle?: boolean;
  key?: string;
  cert?: string;
  SNICallback?: Function;
  timeouts?: { bind?: number };
  retry?: number;
  engine?: Engine;
  /** Request-body cap in bytes for the built-in HTTP path. Default 10 MiB. */
  maxBodySize?: number;
  /** Options forwarded to the engine's attach() (path, protocols, ...). */
  ws?: Omit<EngineAttachOptions, 'server'>;
}

export class Server extends Emitter {
  /** Null with a standalone engine, which owns the network stack itself. */
  httpServer: HttpServer | null;
  wsServer: EngineConnectionSource | null;
  rpc: RpcServer;
  constructor(options: ServerOptions);
  /** The bound address, whichever side owns the listener. */
  address(): { address: string; family: string; port: number } | string | null;
  /** Rooms, forwarded to the core. */
  readonly rooms: RoomRegistry;
  readonly clients: Set<Client>;
  to(...rooms: Array<string>): Broadcast;
  except(...clients: Array<Client>): Broadcast;
  broadcast(name: string, data?: unknown): number;
  /** Cluster-wide presence, introspection and node-to-node messaging. */
  readonly cluster: Cluster;
  /** The local client with this id; undefined when not on this instance. */
  getClient(id: string): Client | undefined;
  /** One event to one client by id, here or on another instance — forwarded to the core. */
  sendTo(clientId: string, name: string, data?: unknown, options?: { room?: string }): boolean;
  listen(): Promise<Server>;
  /**
   * With `drain` (ms): stop intake, let in-flight calls settle up to the
   * window, send every peer 1001 "going away", then tear down what remains.
   */
  close(options?: { drain?: number }): Promise<void>;
}

// ---------------------------------------------------------------------------
// Transports

export interface TransportOptions {
  headers?: Record<string, string>;
  /** The normalized `http.compression` option; the core passes its own. */
  compression?: Readonly<{
    threshold: number;
    filter: ((call: HttpCall) => boolean) | null;
    async: { threshold: number } | null;
    /** The codings, in the server's order — what `encodings` resolved to. */
    encoders: ReadonlyArray<{
      readonly token: string;
      encode(body: Uint8Array): Uint8Array | Promise<Uint8Array>;
    }>;
  }> | null;
}

/**
 * `Content-Encoding` for packet-mode and REST answers — `http: {
 * compression }`, off by default, gzip unless `encodings` says otherwise.
 * A response is encoded when the request's `Accept-Encoding` admits one of
 * the server's codings, the body is at or over `threshold`, nothing upstream set a
 * `Content-Encoding`, and `filter` (when given) says yes; it then carries
 * `Content-Encoding: gzip` and `Vary: Accept-Encoding`. Nothing changes on
 * the client: `fetch` inflates by itself.
 */
/**
 * One `Content-Encoding` the server may answer in: a built-in by name, a
 * built-in with its own knobs, or an application's own coding. Levels
 * default to the measured ones (`bench/algorithms.js`) — Brotli quality 4,
 * zstd level 1 — never zlib's Brotli default of 11, which costs
 * milliseconds a response. `'zstd'` is a TypeError at construction where
 * node:zlib has none (before Node 22.15 / 23.8).
 */
export type HttpEncoding =
  | 'gzip'
  | 'br'
  | 'zstd'
  | { encoding: 'gzip'; /** zlib level, -1..9. */ level?: number; /** zlib memLevel, 1..9. */ memLevel?: number }
  | { encoding: 'br'; /** 0..11 (4). */ quality?: number }
  | { encoding: 'zstd'; /** 1..22 (1). */ level?: number }
  | CustomHttpEncoding;

/**
 * An application's own coding. `encoding` is the `Content-Encoding` token;
 * `encode` takes the whole body and may answer a promise (a throw or a
 * rejection answers the plain body instead). `createStream` — a Node
 * Transform that emits every write's output without waiting for more — is
 * what an SSE response needs; without it the coding serves one-shot
 * answers only and `sse.compression` refuses it.
 */
export interface CustomHttpEncoding {
  encoding: string;
  encode(body: Uint8Array): Uint8Array | Promise<Uint8Array>;
  createStream?(): NodeJS.ReadWriteStream;
}

export interface HttpCompressionOptions {
  /** Bytes; smaller bodies go plain. Default 1024. */
  threshold?: number;
  /** Per request: compress this answer at all? Runs after the cheaper checks. */
  filter?: (call: HttpCall) => boolean;
  /**
   * The codings this server answers in, in ITS order of preference — the
   * first one the request's `Accept-Encoding` admits is used (a weight of
   * zero refuses a coding; other weights say acceptable, not preferred, as
   * in nginx). Default `['gzip']`. `['zstd', 'br', 'gzip']` earns its place
   * on answers from ~16 KB; browsers announce `br` and `zstd` over HTTPS only.
   */
  encodings?: ReadonlyArray<HttpEncoding>;
  /**
   * Bodies at or over `threshold` bytes are encoded on zlib's threadpool and
   * the response is written from the callback — the same shape as
   * `perMessageDeflate.async`. Default threshold 256 KiB; `{}` or `true`
   * takes it. Off by default; a custom coding decides that for itself.
   */
  async?: boolean | { threshold?: number };
}

/** A `compression` option after normalization: the list in order of preference, and its head. */
export interface NormalizedCompression {
  /** The head of the list — what a carrier with no negotiation encodes with. */
  readonly codec: Compressor;
  readonly id: string;
  readonly threshold: number;
  readonly codecs: ReadonlyArray<Readonly<{ codec: Compressor; id: string; threshold: number }>>;
  readonly ids: ReadonlyArray<string>;
}

export type AttachOptions = {
  /**
   * What the application observed about the connection — a transport
   * carries no request of its own. Any subset of a `ClientMeta`: it is
   * normalized like every other entry point's (frozen, `headers` a
   * null-prototype bag, the rest defaulted), so `{ headers }` written by
   * hand and a full meta read the same on `client.meta`.
   */
  meta?: Partial<ClientMeta> | null;
  /**
   * false: a request/response carrier (a broker consumer binding) — calls
   * only, and not counted among connected clients. Default true.
   */
  persistent?: boolean;
  /**
   * @experimental Vouches for a wire the core cannot see into: under
   * `encryption.required`, `attach()` throws without it. A WebRTC data
   * channel is (DTLS, end to end); a broker binding is when it seals its
   * own frames.
   */
  encrypted?: boolean;
  /**
   * What `context.request` shows the calls of this client — the request the
   * channel was signalled over, say. None by default.
   */
  hostRequest?: import('./src/rpc.js').HostRequest | null;
} & (
  | { session?: null; request?: null }
  /** Vouched for by the host. Without a `token` it goes by the client's id, one for each connection. */
  | { session: { token?: string; state?: Record<string, unknown>; [key: string]: unknown }; request?: null }
  | {
      session?: null;
      request: { headers?: Record<string, string | undefined>; url?: string; remoteAddress?: string };
    }
);

/** What RpcServer.attach() accepts: persistent, and announcing 'packet'/'chunk'. */
export interface InboundTransport extends Emitter {
  kind?: string;
  source?: string;
  /** Truthy for a persistent transport; ignored (and cleared) with `persistent: false`. */
  connection?: unknown;
  write(data: string | Uint8Array): boolean;
  /** A packet to the peer (`ServerTransport.send`): the backpressure boolean. */
  send(packet: object, code?: number): boolean;
  /** An error packet to the peer (`ServerTransport.error`). */
  error(code?: number, options?: ErrorOptions): boolean;
  close(): void;
}

export class ServerTransport extends Emitter {
  static transport: {
    http: typeof ServerHttpTransport;
    ws: typeof ServerWsTransport;
    event: typeof ServerEventTransport;
  };
  source: string;
  /** 'http' | 'ws' | 'event' | 'sse' | 'webrtc' | 'wt' — what `Client.transportKind` reports. */
  kind: string;
  /** Set on transports that stay open; `Client.persistent` is its truthiness. */
  connection?: unknown;
  /** False on a text-only transport, where binary streams are refused. */
  binary?: boolean;
  /**
   * The protocol revision this connection speaks (protocol.md#versioning):
   * 2 until whoever attaches the transport lowers it for a peer that reads
   * no framed messages — `setRevision`.
   */
  revision: 1 | 2;
  /** False while a packet holding bytes leaves as JSON — revision 1, or the server's `attachments: false`. */
  attachments: boolean;
  /** The packet codec the server attached the transport with, or null for JSON. */
  codec: WrpcCodec | WrpcConnectionCodec | null;
  constructor(source: string);
  /** Sets the revision and `attachments` with it; emits 'revision' with the one that was left. */
  setRevision(revision: 1 | 2): void;
  error(code?: number, options?: ErrorOptions): boolean;
  /**
   * Returns the transport's backpressure signal (false = above the mark).
   * `serialized`: what the Serialization stage made of the packet's payload
   * — `{ field, payload, projected }`, the payload spliced into the packet's
   * envelope as it was written.
   */
  send(packet: object, code?: number, serialized?: SerializedPayload | null): boolean;
  /** The raw write every send() ends in; returns the same backpressure signal. */
  write(data: string | Uint8Array): boolean;
  /** @experimental A packet as one datagram where the connection has them (WebTransport); false otherwise. */
  writeUnreliable?(text: string): boolean;
  close(): void;
}

declare class ServerHttpTransport extends ServerTransport {
  call: HttpCall;
  headers: Record<string, string>;
  readonly responded: boolean;
  /** True where the host answers errors in a format of its own (`RpcServer#handleRoute`, `given.fail`). */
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
  /** The WWW-Authenticate value a 401 carries (the host's `auth.challenge`), or null. */
  challenge: string | null;
  constructor(call: HttpCall, options?: TransportOptions);
  write(data: string | Buffer, httpCode?: number): boolean;
  /** True when this transport collects a batch frame's answers. */
  readonly batched: boolean;
  getCookies(): Record<string, string>;
  sendSessionCookie(cookieHeader: string): void;
  close(): void;
}
export type { ServerHttpTransport };

declare class ServerWsTransport extends ServerTransport {
  connection: WrpcSocket | Connection;
  constructor(connection: WrpcSocket | Connection, meta?: { remoteAddress?: string });
  write(data: string | Buffer): boolean;
  close(): void;
}
export type { ServerWsTransport };

declare class ServerEventTransport extends ServerTransport {
  port: MessagePort;
  /** Set to the transport itself: a port stays open, so the Client is persistent. */
  connection: ServerEventTransport;
  /** The newest revision the server behind the port speaks; `attachPort` lowers it for a server that sends no frames. */
  max: 1 | 2;
  constructor(port: MessagePort);
  /** The page named revision `v` on its first ping: the port speaks the older of the two; answers this end's `max`. */
  negotiate(v: unknown): 1 | 2;
  write(data: string | Buffer): boolean;
  close(): void;
}
export type { ServerEventTransport };

/**
 * Per-request response headers: security defaults + CORS for `origin`, and
 * `wrpc-version: 2` when `revision` (the server's newest, default 1) is 2.
 */
export function buildHeaders(
  cors?: CorsOptions | null,
  origin?: string,
  revision?: 1 | 2,
  hsts?: string | false,
): Record<string, string>;
