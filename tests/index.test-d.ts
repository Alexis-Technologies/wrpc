import { expectAssignable, expectError, expectType } from 'tsd';
import { trace as otelTrace } from '@opentelemetry/api';
import * as wrpc from '../index.js';
import { ConfigError, ArgumentError } from '../index.js';
import { defineHooks } from '../src/client/hooks.js';
import type { ErrorCode } from '../index.js';

// The wt transport is its own subpath's (tests/wt.test-d.ts), never the main entry's.
expectError(wrpc.ClientWtTransport);
import type {
  Emitter,
  WrpcClient,
  WrpcClientOptions,
  WrpcError,
  Server,
  RpcServer,
  Client,
  ClientHost,
  Context,
  Session,
  ServerTransport,
  WrpcReadable,
  WrpcWritable,
  ClientTransport,
  ServerHttpTransport,
  Router,
  Procedure,
  RoomRegistry,
  Broadcast,
  SessionStore,
  HttpCall,
} from '../index.js';
import type { Engine, EngineConnectionSource } from '../src/engine/index.js';

expectType<typeof Emitter>(wrpc.Emitter);
expectType<typeof WrpcClient>(wrpc.WrpcClient);
// The worker's half is its own subpath's (tests/worker.test-d.ts).
expectError(wrpc.WrpcClientProxy);
// The `event` transport's worker: a ServiceWorker, a SharedWorker (through
// its port), a dedicated Worker or a raw MessagePort.
expectAssignable<WrpcClientOptions>({ worker: {} as ServiceWorker });
expectAssignable<WrpcClientOptions>({ worker: {} as SharedWorker });
expectAssignable<WrpcClientOptions>({ worker: {} as Worker });
expectAssignable<WrpcClientOptions>({ worker: {} as MessagePort });
expectError<WrpcClientOptions>({ worker: 'sw.js' });
// Or a function asked on every open: the worker of the last one may be gone.
declare const container: ServiceWorkerContainer;
expectAssignable<WrpcClientOptions>({ worker: () => container.controller });
expectAssignable<WrpcClientOptions>({ worker: async () => (await container.ready).active });
expectAssignable<WrpcClientOptions>({ worker: () => undefined });
expectAssignable<wrpc.WorkerSource>({} as SharedWorker);
expectAssignable<wrpc.WorkerTarget>({} as Worker);
expectError<WrpcClientOptions>({ worker: () => 'sw.js' });
expectType<typeof WrpcError>(wrpc.WrpcError);
expectType<typeof Server>(wrpc.Server);
expectType<typeof RpcServer>(wrpc.RpcServer);
expectType<typeof Client>(wrpc.Client);
expectType<typeof Context>(wrpc.Context);
expectType<typeof Session>(wrpc.Session);
expectType<typeof ServerTransport>(wrpc.ServerTransport);
expectType<typeof WrpcReadable>(wrpc.WrpcReadable);
expectType<typeof WrpcWritable>(wrpc.WrpcWritable);
expectType<typeof Router>(wrpc.Router);
expectType<typeof Procedure>(wrpc.Procedure);

// Engine internals moved to the '@alexify/wrpc/ws' subpath (see ws.test-d.ts)
expectError(wrpc.WebsocketServer);
expectError(wrpc.Connection);
expectError(wrpc.Frame);
expectError(wrpc.FrameParser);

// Router / procedures
const router = wrpc.defineRouter({
  chat: {
    send: wrpc.procedure({
      access: 'public',
      handler: async (context, args) => {
        expectType<Context>(context);
        return { ok: true, args };
      },
    }),
    shorthand: async () => 42,
  },
  'auth.v1': {
    signIn: { handler: async () => true },
  },
});
expectType<Router>(router);
expectType<Procedure | null>(router.getProcedure('chat', '*', 'send'));

// The REST version strategy: 'path' or a function taking the vN token
expectAssignable<Parameters<typeof wrpc.defineRouter>[1]>({ rest: { version: 'path' } });
expectAssignable<Parameters<typeof wrpc.defineRouter>[1]>({
  rest: { version: (version: string, path: string) => `/${version}${path}` },
});
expectError(wrpc.defineRouter({}, { rest: { version: 'header' } }));

// Inbound events: the reserved `on` key, handlers shaped like procedures
const eventful = wrpc.defineRouter({
  chat: {
    send: async () => ({ ok: true }),
    on: {
      typing: async (context, data) => {
        expectType<Context>(context);
        void data;
      },
      seen: { access: 'session', handler: async () => {} },
    },
  },
});
expectType<Procedure | null>(eventful.getEventHandler('chat', '*', 'typing'));
expectType<Procedure | null>(eventful.getEventHandler('chat', undefined, 'typing'));
expectType<Router>(router.merge(router));
expectType<Procedure>(wrpc.procedure(async () => 1));
expectError(wrpc.procedure({ access: 'public' })); // handler is required
expectAssignable<wrpc.ProcedureOptions>({
  handler: async () => 1,
  input: (value: unknown) => value,
  timeout: 5000,
  queue: { concurrency: 8, size: 16, timeout: 1000 },
  meta: { description: 'x' },
});

// The codegen descriptor: a closed shape language, so a typo is a type error
// rather than a silent `unknown` in whatever the CLI generates.
expectAssignable<wrpc.Signature>({ args: { room: 'string', 'limit?': 'number' }, returns: 'boolean' });
expectAssignable<wrpc.Signature>({ args: 'object', data: [{ id: 'string', tags: 'string[]' }] });
expectAssignable<wrpc.Signature>({});
expectAssignable<wrpc.SignatureShape>({ nested: { deeper: ['string'] } });
// An array describes an array OF one shape, so a tuple is not a descriptor
expectError<wrpc.Signature>({ args: ['string', 'number'] });
expectError<wrpc.Signature>({ args: 42 });
expectError<wrpc.Signature>({ nonsense: 'string' });
expectAssignable<wrpc.ProcedureOptions>({
  handler: async () => 1,
  signature: { args: { text: 'string' }, returns: { id: 'string' } },
});

// Subscriptions: an async generator handler is one, and so is the explicit
// spelling; both scaffold subscribe/iterate on the client.
const feed = wrpc.defineRouter({
  chat: {
    onMessage: {
      access: 'public',
      handler: async function* (context, args, options) {
        expectType<Context>(context);
        expectType<AbortSignal>(options.signal);
        expectType<string | undefined>(options.lastEventId);
        void args;
        yield wrpc.tracked('1', { text: 'hi' });
      },
    },
    onTyping: wrpc.procedure.subscription({
      access: 'public',
      handler: async function* () {
        yield { typing: true };
      },
    }),
  },
});
expectType<Procedure | null>(feed.getProcedure('chat', '*', 'onMessage'));
// queue and timeout mean something else for a stream, so they are refused
expectError(wrpc.procedure.subscription({ handler: async function* () {}, timeout: 100 }));

declare const subscriptionMethod: wrpc.SubscriptionMethod;
expectType<'subscription'>(subscriptionMethod.kind);
const subscription = subscriptionMethod.subscribe({ room: 'a' }, { lastEventId: '3', onData: () => {} });
expectType<string>(subscription.id);
expectType<string | undefined>(subscription.lastEventId);
expectType<boolean>(subscription.closed);
expectType<boolean>(subscription.unsubscribe());

// The resume primitives
const log = wrpc.createEventLog<{ text: string }>({ size: 10 });
expectType<string>(log.push({ text: 'hi' }));
expectType<Array<wrpc.Tracked<{ text: string }>> | null>(log.since('2'));
expectType<string | null>(log.lastEventId);
const stream = wrpc.createEventStream<number>({ highWaterMark: 4 });
expectType<boolean>(stream.push(1));
expectType<void>(stream.end());
expectType<number>(stream.dropped);

// Sessions
expectAssignable<SessionStore>(new wrpc.MemorySessionStore());
// A store may answer false to a conditional update; one that ignores the option still fits.
expectAssignable<SessionStore>({
  get: async () => null,
  set: async (_token: string, _data: object, options?: { create: boolean }) => options?.create !== false,
  delete: async () => {},
});
expectAssignable<SessionStore>({ get: async () => null, set: async () => {}, delete: async () => {} });
expectAssignable<wrpc.SessionsOptions>({
  store: new wrpc.MemorySessionStore(),
  cookie: { name: 'sid', secure: false, sameSite: 'Strict', maxAge: 3600 },
  generateToken: () => 'token',
});

// Server options: router-based signature; the old (application, options) is gone
expectAssignable<wrpc.ServerOptions>({ router });
expectAssignable<wrpc.ServerOptions>({
  router,
  host: 'localhost',
  port: 8000,
  protocol: 'http',
  basePath: '/rpc',
  cors: { origins: ['https://app.example'], credentials: true },
  ws: { pingInterval: 5000, perMessageDeflate: true },
});
expectAssignable<wrpc.CorsOptions>({ origins: (origin: string) => origin.endsWith('.example') });
expectError<wrpc.ServerOptions>({ router, kind: 'server' });

// The logger option: a Console and a structured logger both fit the same
// all-optional shape, and `false` is the way to silence a server outright.
expectAssignable<wrpc.WrpcLogger>(globalThis.console);
declare const pinoLike: {
  level: string;
  child(bindings: Record<string, unknown>): typeof pinoLike;
  info(entry: object, message?: string): void;
  debug(entry: object, message?: string): void;
  warn(entry: object, message?: string): void;
  error(entry: object, message?: string): void;
};
expectAssignable<wrpc.WrpcLogger>(pinoLike);
expectAssignable<wrpc.ServerOptions>({ router, logger: false });
expectAssignable<wrpc.ServerOptions>({ router, logger: pinoLike });
expectAssignable<wrpc.RpcServerOptions>({ router, logger: globalThis.console });
expectError<wrpc.ServerOptions>({ router, logger: 'verbose' });
expectAssignable<wrpc.WrpcClientOptions>({ logger: pinoLike });
expectAssignable<wrpc.WrpcClientOptions>({ logger: false });

// Telemetry: both injection modes, and a real OTel span shape assignable to
// the structural view without importing @opentelemetry/api.
declare const tracer: wrpc.WrpcTracer;
declare const meter: wrpc.WrpcMeter;
declare const otelApi: wrpc.WrpcTelemetryApi;
expectAssignable<wrpc.ServerOptions>({ router, telemetry: { api: otelApi } });
expectAssignable<wrpc.ServerOptions>({ router, telemetry: { tracer, meter, includeIdentity: false } });
expectAssignable<wrpc.RpcServerOptions>({ router, telemetry: { tracer } });
expectAssignable<wrpc.RpcServerOptions>({ router, telemetry: null });
expectAssignable<wrpc.WrpcSpan>({ end: () => {} });
expectError<wrpc.ServerOptions>({ router, telemetry: { tracer: 'a tracer' } });

// RpcServer core surface
declare const rpc: RpcServer;
expectType<Router>(rpc.router);
expectType<string>(rpc.basePath);
expectType<Set<Client>>(rpc.clients);
expectType<Promise<void>>(rpc.close());

// The seam under @alexify/wrpc/webrtc's attachChannel: any inbound transport is a client.
declare const inbound: wrpc.InboundTransport;
expectType<Client>(rpc.attach(inbound));
expectType<Client>(rpc.attach(inbound, { meta: null }));
// A meta may be any subset of a ClientMeta: attach() normalizes it.
expectType<Client>(rpc.attach(inbound, { meta: { headers: { 'x-tenant': 't1' } } }));
expectType<Client>(rpc.attach(inbound, { meta: { url: '/x', remoteAddress: '10.0.0.7' } }));
expectError(rpc.attach(inbound, { meta: 'x-tenant: t1' }));
// limits is what the runtime hands out: the caps, the normalized socket
// compression and whether attachments are on.
expectType<number>(rpc.limits.maxBatch);
expectType<number>(rpc.limits.maxCalls);
expectType<number>(rpc.limits.maxStreamBuffer);
expectType<number>(rpc.limits.maxOutboundStreams);
expectType<boolean>(rpc.limits.attachments);
expectType<import('../index.js').NormalizedCompression | null>(rpc.limits.compression);
expectType<ReadonlyArray<string> | undefined>(rpc.limits.compression?.ids);
expectError((rpc.limits.maxBatch = 1));
expectError(rpc.attach({ write() {} }));

// Rooms: chainable targets, a local recipient count
declare const someClient: Client;
expectType<Broadcast>(rpc.to('chat'));
expectType<Broadcast>(rpc.to('chat', 'lobby').except(someClient).local());
expectType<number>(rpc.to('chat').emit('message', { text: 'hi' }));
expectType<number>(rpc.to('chat').emit('bulk', { rows: [] }, { compress: false }));
expectType<number>(rpc.to('chat').emit('pos', { x: 1 }, { unreliable: true, compress: false }));
expectError(rpc.to('chat').emit('bulk', {}, { compress: 'no' }));
expectType<boolean>(someClient.sendShared({ text: '{}', frames: null, compress: true }));
expectType<boolean>(someClient.sendRaw('{}', { compress: false }));
expectType<boolean>(someClient.send({ type: 'event' }, { compress: false }));
someClient.sendEvent('chat/bulk', {}, { compress: false });
expectType<number>(rpc.broadcast('announce'));
expectType<Array<string> | null>(rpc.to('chat').rooms);
expectType<RoomRegistry>(rpc.rooms);
expectType<Set<Client>>(rpc.rooms.members('chat'));
expectType<string>(rpc.instanceId);
expectType<boolean>(someClient.join('chat'));
expectType<boolean>(someClient.leave('chat'));
expectType<Set<string>>(someClient.rooms);
expectAssignable<HttpCall>({
  method: 'POST',
  url: '/api',
  headers: {},
  body: '{}',
  respond: (response) => {
    expectType<number>(response.status);
  },
});

// Server is an Emitter and exposes the core
declare const server: Server;
expectAssignable<Emitter>(server);
expectType<RpcServer>(server.rpc);
expectType<Promise<Server>>(server.listen());
expectType<Promise<void>>(server.close());

// A standalone engine (uWebSockets.js) owns the network stack, so there is
// no node http server: read the bound address through server.address().
expectType<import('node:http').Server | null>(server.httpServer);
expectType<EngineConnectionSource | null>(server.wsServer);
expectType<{ address: string; family: string; port: number } | string | null>(server.address());
expectError(server.address('http'));

// Engines are injected through ServerOptions.engine
declare const engine: Engine;
expectAssignable<wrpc.ServerOptions>({ router, engine });
expectAssignable<wrpc.ServerOptions>({ router, engine, ws: { path: '/ws' } });
expectError<wrpc.ServerOptions>({ router, engine: { name: 'broken' } });

// Client sessions are store-backed and async where they touch the store
declare const client: Client;
expectType<boolean>(client.initializeSession());
expectType<boolean>(client.startSession('token', {}));
expectType<Promise<boolean>>(client.restoreSession('token'));
expectType<Promise<boolean>>(client.finalizeSession());
expectType<Promise<unknown>>(client.sessionReady);
expectType<Promise<void>>(client.emit('room/event', { x: 1 }));

// Context.session mirrors the live client session
declare const context: Context;
expectType<Session | null>(context.session);
// ...and Context.server is how a handler reaches rooms: the host contract
// an RpcServer and a WebRTC PeerHost both satisfy (narrow for the rest)
expectType<ClientHost | null>(context.server);
expectType<ClientHost | null>(client.server);
declare const rpcServer: RpcServer;
expectAssignable<ClientHost>(rpcServer);
if (context.server instanceof wrpc.RpcServer) expectType<RpcServer>(context.server);

// Every public getter of Context and Client is typed: the documented
// `context.log.info(...)` pattern must compile, and so must the rest —
// this block is what makes .d.ts drift a CI failure instead of a user bug.
expectType<Context['log']>(context.log);
context.log.info({ event: 'probe' }, 'message');
expectType<string>(context.uuid);
expectType<Record<string, unknown>>(context.state);
expectType<AbortSignal | null>(context.signal);
expectType<Client>(context.client);
// The call identity: the wire target and the resolved procedure
expectType<string | null>(context.method);
expectType<wrpc.Procedure | null>(context.procedure);
// onDisconnect's payload carries the pre-destroy room snapshot
expectAssignable<wrpc.ConnectionHook>((_client: Client, payload: { rooms: Set<string> } | null) => void payload);
expectType<Client['log']>(client.log);
expectType<string>(client.transportKind);
expectType<boolean>(client.persistent);
expectType<boolean>(client.gone);
expectType<boolean>(client.binary);
expectType<string>(client.generateId());
expectType<number>(client.maxCalls);
expectType<number>(client.maxSubscriptions);
expectType<Set<string>>(client.rooms);

// The Phase-2 options compile everywhere they are accepted
expectAssignable<wrpc.WrpcClientOptions>({ generateId: () => 'id-1', protocols: ['wrpc.v1'] });
expectAssignable<wrpc.WrpcClientOptions>({ protocols: [] });
expectAssignable<wrpc.RpcServerOptions>({ router, generateId: () => 'id-1' });
expectAssignable<wrpc.RpcServerOptions>({ router, introspection: 'session', maxCalls: 64 });
expectAssignable<wrpc.RpcServerOptions>({ router, maxStreams: 16, maxStreamBuffer: 8 * 1024 * 1024 });
// http.compression: off unless asked for; every field optional, the filter sees the abstract call
expectAssignable<wrpc.RpcServerOptions>({ router, http: { compression: true } });
expectAssignable<wrpc.RpcServerOptions>({ router, http: {} });
// http.hsts: the Strict-Transport-Security value, or false for none
expectAssignable<wrpc.RpcServerOptions>({ router, http: { hsts: 'max-age=63072000; includeSubDomains' } });
expectAssignable<wrpc.RpcServerOptions>({ router, http: { hsts: false } });
expectError<wrpc.RpcServerOptions>({ router, http: { hsts: true } });
expectAssignable<wrpc.RpcServerOptions>({
  router,
  http: {
    compression: {
      threshold: 2048,
      encodings: ['zstd', { encoding: 'br', quality: 5 }, { encoding: 'gzip', level: 6, memLevel: 8 }],
      filter: (call) => call.method === 'POST',
      async: { threshold: 65536 },
    },
  },
});
expectAssignable<wrpc.HttpCompressionOptions>({ async: true });
// An application's own coding, one-shot or streaming; the zlib knobs live in the coding they belong to
expectAssignable<wrpc.HttpEncoding>({ encoding: 'x-mine', encode: (body: Uint8Array) => body });
expectAssignable<wrpc.HttpEncoding>({ encoding: 'x-mine', encode: async (body: Uint8Array) => body });
expectError<wrpc.HttpCompressionOptions>({ encodings: ['deflate'] });
expectError<wrpc.HttpCompressionOptions>({ level: 6 });
expectError<wrpc.HttpEncoding>({ encoding: 'br', level: 5 });
// A dictionary from the router, and the codec over it, injected anywhere a codec goes
expectType<Uint8Array>(wrpc.buildDictionary(router));
expectType<Uint8Array>(wrpc.buildDictionary(router, { limit: 8192 }));
const dictCodec = wrpc.dictionaryCompressor(wrpc.buildDictionary(router), { threshold: 32 });
expectType<number | null>(wrpc.dictionaryCompressor('d', { async: { threshold: 65536 } }).async);
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ wt: { compression: { async: true } } });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ wt: { compression: { async: 'soon' } } });
expectAssignable<wrpc.Compressor>(dictCodec);
expectType<Uint8Array>(dictCodec.dictionary);
expectAssignable<wrpc.RpcServerOptions>({ router, compression: { codec: dictCodec } });
// Per-message compression (WebTransport, WebRTC): a structural codec, negotiated by id
expectType<boolean>(wrpc.isCompressor({}));
declare const maybeCodec: unknown;
if (wrpc.isCompressor(maybeCodec)) expectType<string>(maybeCodec.id);
expectAssignable<wrpc.Compressor>({ id: 'x', encode: (b: Uint8Array) => b, decode: (b: Uint8Array) => b });
expectAssignable<wrpc.Compressor>({
  id: 'x',
  threshold: 512,
  encode: async (b: Uint8Array) => b,
  decode: async (b: Uint8Array, max: number) => b.subarray(0, max),
});
expectError<wrpc.Compressor>({ encode: (b: Uint8Array) => b, decode: (b: Uint8Array) => b });
expectAssignable<wrpc.CompressionOptions>({ threshold: 2048 });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({
  transport: wrpc.ClientWsTransport,
  compression: true,
});
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ wt: { compression: { threshold: 4096 } } });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ wt: { maxBackpressure: 0 } });
// The marks the ws transport paces its writers by, on connect() and on the
// worker proxy, which owns the socket there.
expectAssignable<wrpc.WsTransportOptions>({ highWaterMark: 1 << 20, lowWaterMark: 1 << 18, maxHighWaterMark: 1 << 24 });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ ws: { highWaterMark: 65536 } });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ streamHoldTimeout: 60_000 });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ streamHoldTimeout: '5m' });
expectAssignable<wrpc.RpcServerOptions>({ router, streamHoldTimeout: Infinity });
expectAssignable<wrpc.RpcServerOptions>({ router, observerTimeout: 0 });
expectError<wrpc.RpcServerOptions>({ router, observerTimeout: '1s' });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ observerTimeout: Infinity });
// How many streams one end may have open towards the other: its own to cap.
expectAssignable<wrpc.RpcServerOptions>({ router, maxOutboundStreams: 16 });
expectAssignable<wrpc.RpcServerOptions>({ router, maxOutboundStreams: Infinity });
expectError<wrpc.RpcServerOptions>({ router, maxOutboundStreams: '16' });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ maxOutboundStreams: 8 });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ maxOutboundStreams: true });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ ws: { highWaterMark: '1mb' } });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ compression: 'zstd' });
// A platform codec by name, or built with its own level — the name lives under `codec`
expectAssignable<wrpc.CompressionOptions>({ codec: 'zstd' });
expectAssignable<wrpc.CompressionOptions>({ codec: 'brotli', async: true });
expectError<wrpc.CompressionOptions>({ codec: 'lz4' });
// …or a list in order of preference, names and injected codecs alike
expectAssignable<wrpc.CompressionOptions>({ codec: ['zstd', wrpc.brotliCompressor({ quality: 5 }), 'deflate-raw'] });
expectError<wrpc.CompressionOptions>({ codec: ['zstd', 'lz4'] });
expectAssignable<wrpc.RpcServerOptions>({ router, rooms: { compression: { codec: ['deflate-raw', 'zstd'] } } });
expectAssignable<wrpc.RpcServerOptions>({ router, compression: { codec: 'zstd' } });
expectAssignable<wrpc.Compressor>(wrpc.deflateCompressor({ level: 1 }));
expectAssignable<wrpc.Compressor>(wrpc.brotliCompressor({ quality: 5, threshold: 256 }));
expectType<number | null>(wrpc.zstdCompressor({ level: 3, async: { threshold: 65536 } }).async);
expectError(wrpc.brotliCompressor({ level: 5 }));
expectAssignable<wrpc.RpcServerOptions>({ router, rooms: { compression: { codec: wrpc.zstdCompressor() } } });
// The backplane envelopes, per layer
expectAssignable<wrpc.RpcServerOptions>({ router, rooms: { compression: true, maxMessage: 1 << 20 } });
expectAssignable<wrpc.RpcServerOptions>({ router, cluster: { secret: 's', compression: { threshold: 0 } } });
expectError<wrpc.RoomsOptions>({ compression: 'lz4' });
// Binary attachments: a switch on both ends
expectAssignable<wrpc.RpcServerOptions>({ router, attachments: false });
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ attachments: false });
expectError<wrpc.RpcServerOptions>({ router, attachments: 'auto' });
// The socket side: a Node ws client's frames
expectAssignable<wrpc.RpcServerOptions>({ router, compression: true, maxMessage: 1 << 20 });
expectError<wrpc.RpcServerOptions>({ router, compression: 'lz4' });
declare const negotiatedClient: wrpc.Client;
expectType<{ readonly id: string; readonly threshold: number } | null>(negotiatedClient.compression);
expectError<wrpc.RpcServerOptions>({ router, http: { compression: 'gzip' } });
expectError<wrpc.RpcServerOptions>({ router, http: { compression: { threshold: 'big' } } });
expectAssignable<wrpc.ServerOptions>({ router, maxBodySize: 1024 });

// Cluster: identity, replicated presence, introspection, commands, messaging
expectType<string>(client.id);
expectType<Record<string, unknown>>(client.data);
expectType<Promise<unknown>>(client.ask('chat/confirm', { q: 1 }, { timeout: 1000 }));
expectType<Promise<unknown>>(client.expectAnswer('id-1', 1000));
expectType<boolean>(client.settleAnswer({ id: 'id-1', result: 1 }));
expectType<wrpc.Cluster>(rpc.cluster);
expectType<Client | undefined>(rpc.getClient('node-1.abc'));
// The shell delegates, and Cluster is a VALUE export (instanceof works).
expectType<wrpc.Cluster>(server.cluster);
expectType<Client | undefined>(server.getClient('node-1.abc'));
expectType<typeof wrpc.Cluster>(wrpc.Cluster);
expectType<string>(rpc.cluster.instanceId);
expectType<string>(rpc.cluster.epoch);
expectType<boolean>(rpc.cluster.connected);
expectType<number>(rpc.cluster.count('chat'));
expectType<{ total: number; instances: Record<string, number> }>(rpc.cluster.presence('chat'));
expectType<Array<string>>(rpc.cluster.instances());
expectType<Promise<Array<wrpc.ClientDescriptor> & { incomplete?: boolean; truncated?: boolean }>>(
  rpc.cluster.fetchClients({ room: 'x' }),
);
expectType<void>(rpc.cluster.join('node-1.abc', 'ops'));
expectType<void>(rpc.cluster.leave({ room: 'chat' }, 'archive'));
expectType<void>(rpc.cluster.disconnect({}));
expectType<void>(rpc.cluster.sendEvent('cache/invalidate', { key: 'users' }));
expectType<Promise<wrpc.ClusterAskResult>>(rpc.cluster.ask('stats', {}, { timeout: 500 }));
expectType<void>(rpc.cluster.respond('stats', (data, from) => ({ data, from })));
rpc.cluster.respond(
  'export',
  (data, from, { principal, state }) => {
    expectType<wrpc.Principal | null>(principal);
    return state.record;
  },
  { schema: { data: { type: 'object' }, returns: (value) => value }, auth: { identity: 'principal' } },
);
expectError(rpc.cluster.respond('export', () => 1, { schema: { result: {} } }));
expectType<boolean>(rpc.cluster.unrespond('stats'));
expectAssignable<wrpc.RpcServerOptions>({ router, cluster: { presenceInterval: 1000, requestTimeout: 500 } });

// Acks: the broadcast question aggregates, never rejects
expectType<Promise<wrpc.AskResult>>(rpc.to('chat').ask('chat/poll', { q: 1 }, { timeout: 1000 }));
declare const askResult: wrpc.AskResult;
expectType<Array<unknown>>(askResult.answers);
expectType<Array<{ message: string; code: number; details?: unknown }>>(askResult.errors);
expectType<number>(askResult.expected);
expectType<boolean>(askResult.incomplete);

// Hooks: three registration levels type-check, unknown phases do not
const hook: wrpc.Hook = async (ctx, payload) => {
  void ctx.state;
  void payload;
};
expectAssignable<wrpc.RouterHooks>({ onRequest: hook, preHandler: [hook, hook] });
expectAssignable<wrpc.RouterHooks>({ onConnect: async (c) => void c.transportKind });
expectError<wrpc.RouterHooks>({ onRequets: hook });
expectError<wrpc.UnitHooks>({ onConnect: hook });
wrpc.defineRouter({}, { hooks: { onRequest: hook } }).addHook('onError', hook);
expectAssignable<wrpc.ProcedureOptions>({
  handler: async () => null,
  preHandler: hook,
  preSerialization: [hook],
});
expectError<wrpc.ProcedureOptions>({ handler: async () => null, access: 'admin' });

// Transport subclasses are type-only: not reachable as runtime values...
expectError(wrpc.ClientTransport);
expectError(wrpc.ServerHttpTransport);
expectError(wrpc.ServerWsTransport);
expectError(wrpc.ServerEventTransport);
// ...but their types stay usable through the static registries
declare const clientWs: ClientTransport;
expectType<boolean>(clientWs.active);
// The transports a url's scheme picks are the main entry's, as classes
expectAssignable<ClientTransport>(new wrpc.ClientWsTransport('ws://localhost'));
expectType<'ws'>(wrpc.ClientWsTransport.kind);
expectType<string>(new wrpc.ClientWsTransport('ws://localhost').protocol);
expectAssignable<ClientTransport>(new wrpc.ClientHttpTransport('http://localhost'));
expectType<'http'>(wrpc.ClientHttpTransport.kind);
declare const httpTransport: ServerHttpTransport;
expectType<Record<string, string>>(httpTransport.getCookies());
expectType<boolean>(httpTransport.responded);

// buildHeaders computes per-request CORS headers
expectType<Record<string, string>>(wrpc.buildHeaders());
expectType<Record<string, string>>(wrpc.buildHeaders({ origins: ['https://a'] }, 'https://a'));
expectType<Record<string, string>>(wrpc.buildHeaders(null, undefined, 2));

// Every server transport says the revision it speaks, and changes it in one place.
declare const anyTransport: wrpc.ServerTransport;
expectType<1 | 2>(anyTransport.revision);
// Declared from birth: every transport has both fields, the send path one shape.
expectType<boolean>(anyTransport.attachments);
expectType<wrpc.WrpcCodec | wrpc.WrpcConnectionCodec | null>(anyTransport.codec);
expectType<void>(anyTransport.setRevision(1));
declare const portTransport: InstanceType<typeof wrpc.ServerTransport.transport.event>;
expectType<1 | 2>(portTransport.negotiate(2));
expectType<1 | 2>(portTransport.max);

// WrpcClientOptions: real proxy option is typed, phantom handlers are gone
expectAssignable<wrpc.WrpcClientOptions>({ proxy: (data: string) => void data });
expectError<wrpc.WrpcClientOptions>({ packetHandler: (data: string) => void data });

// Resilience options: backoff, heartbeat, and their off switches
expectAssignable<wrpc.WrpcClientOptions>({
  reconnect: { minDelay: 100, maxDelay: 5000, factor: 1.5, jitter: false, retries: 10, stableAfter: 1000 },
  heartbeat: { interval: 1000, timeout: 200 },
  random: () => 0.5,
});
expectAssignable<wrpc.WrpcClientOptions>({ reconnect: false, heartbeat: false });
expectAssignable<wrpc.WrpcClientOptions>({ connectTimeout: 5000 });
expectAssignable<wrpc.WrpcClientOptions>({ connectTimeout: false });
expectError<wrpc.WrpcClientOptions>({ connectTimeout: '5s' });
expectError<wrpc.WrpcClientOptions>({ reconnect: { minDelay: '100' } });
expectError<wrpc.WrpcClientOptions>({ reconnect: { stableAfter: '1s' } });
declare const wsClient: WrpcClient;
expectType<number>(wsClient.attempt);
expectType<void>(wsClient.sendEvent('chat/typing', { on: true }));
// use(): the static introspection artifact — raw system/introspect shape
expectType<WrpcClient>(wsClient.use({ chat: { ping: { access: 'public' } } }));
expectAssignable<Parameters<WrpcClient['use']>[0]>({
  chat: {
    ping: { access: 'public' },
    onMessage: { access: 'public', kind: 'subscription' },
    create: {
      access: 'public',
      http: { method: 'POST', path: '/chats', status: 201 },
      schema: { body: { type: 'object' } },
    },
  },
});
expectError(wsClient.use('nope'));
expectError(wsClient.use({ chat: { ping: { kind: 'subscription' } } })); // access is required
// The receiving half of a server ask: one responder per name.
expectType<void>(wsClient.respond('chat/confirm', (data) => ({ ok: true, data })));
expectType<void>(wsClient.respond('chat/confirm', async () => 'answer'));
expectType<boolean>(wsClient.unrespond('chat/confirm'));

// ---------------------------------------------------------------------------
// Contract-first typed client. The contract is a plain interface; nothing is
// generated, and an UNtyped client must keep behaving exactly as it did.

interface Contract {
  chat: {
    send(args: { text: string }): Promise<{ id: string }>;
    ping(): Promise<void>;
    find(args?: { q: string }): Promise<Array<string>>;
    /** A handler declared without a promise is still awaited on the wire. */
    sync(args: { a: 1 }): { done: true };
    onMessage: wrpc.SubscriptionContract<{ room: string }, { text: string }>;
    onTick: wrpc.SubscriptionContract<void, number>;
  };
  'auth.v1': {
    signIn(args: { login: string }): Promise<{ token: string }>;
  };
}

declare const typed: WrpcClient<Contract>;

// A call keeps its declared argument and gains the trailing CallOptions
expectType<Promise<{ id: string }>>(typed.api.chat.send({ text: 'hi' }));
expectType<Promise<{ id: string }>>(typed.api.chat.send({ text: 'hi' }, { signal: AbortSignal.timeout(1) }));
expectType<Promise<Array<string>>>(typed.api.chat.find());
expectType<Promise<Array<string>>>(typed.api.chat.find({ q: 'x' }, {}));
expectType<Promise<{ done: true }>>(typed.api.chat.sync({ a: 1 }));
expectType<Promise<{ token: string }>>(typed.api['auth.v1'].signIn({ login: 'a' }));
expectError(typed.api.chat.send({ text: 42 }));
expectError(typed.api.chat.send());
expectError(typed.api.chat.missing({}));
expectError(typed.api.missing);
expectError(typed.api.chat.send({ text: 'x' }, { signal: 'now' }));

// A zero-argument member KEEPS its args slot, because slot 0 on the wire is
// always the procedure's arguments. Typing it away would make `ping({signal})`
// compile and then send `{"signal":{}}` as the args, dropping the cancellation.
expectType<Promise<void>>(typed.api.chat.ping());
expectType<Promise<void>>(typed.api.chat.ping(undefined));
expectType<Promise<void>>(typed.api.chat.ping(undefined, { signal: AbortSignal.timeout(1) }));
expectError(typed.api.chat.ping({ signal: AbortSignal.timeout(1) }));

// A procedure takes ONE args object, so these cannot be called as declared
interface Malformed {
  unit: {
    two(a: number, b: string): Promise<void>;
    variadic(...args: Array<number>): Promise<void>;
    notAMethod: string;
  };
}
declare const malformed: WrpcClient<Malformed>;
expectError(malformed.api.unit.two(1, 'a'));
expectError(malformed.api.unit.variadic(1, 2, 3));
expectError(malformed.api.unit.notAMethod());
expectType<wrpc.InvalidContractMember>(malformed.api.unit.notAMethod);

// `load` only accepts unit keys the contract declares
expectType<Promise<void>>(typed.load('chat', 'auth.v1'));
expectError(typed.load('missing'));

// A subscription is NOT callable: it answers with a stream
expectType<'subscription'>(typed.api.chat.onMessage.kind);
expectError(typed.api.chat.onMessage({ room: 'a' }));
expectType<wrpc.Subscription>(typed.api.chat.onMessage.subscribe({ room: 'a' }));
expectType<wrpc.Subscription>(
  typed.api.chat.onMessage.subscribe({ room: 'a' }, { onData: (data) => expectType<{ text: string }>(data) }),
);
// `void` args mean the argument may be left out entirely
expectType<wrpc.Subscription>(typed.api.chat.onTick.subscribe());
expectType<wrpc.Subscription>(
  typed.api.chat.onTick.subscribe(undefined, { onData: (data) => expectType<number>(data) }),
);
expectError(typed.api.chat.onMessage.subscribe({ room: 42 }));
expectType<AsyncIterableIterator<{ text: string }> & { subscription: wrpc.Subscription }>(
  typed.api.chat.onMessage.iterate({ room: 'a' }),
);
// A unit is still an Emitter — that is where server -> client events arrive
expectType<void>(typed.api.chat.on('message', () => {}));

// connect() is WrpcClient.connect under a name that carries the type argument
expectType<Promise<WrpcClient<Contract>>>(wrpc.connect<Contract>('wss://host'));
expectType<Promise<WrpcClient<Contract>>>(wrpc.WrpcClient.connect<Contract>('wss://host'));
// ...and with no contract, nothing changes: `api` stays the loose record
expectType<Promise<WrpcClient>>(wrpc.connect('ws://host'));
declare const untyped: WrpcClient;
expectType<Emitter & Record<string, any>>(untyped.api.anything);
// Deliberately `any`, not `Promise<unknown>`: an untyped client cannot know
// what a method takes or answers, and a cast at every call site is worse.
expectType<any>(untyped.api.anything.whatever({ x: 1 }));
expectType<Promise<void>>(untyped.load('anything'));

// client.meta / context.meta: the connection's presented metadata
declare const serverClient: wrpc.Client;
declare const serverContext: wrpc.Context;
expectType<string>(serverClient.meta.url);
expectType<string>(serverClient.meta.protocol);
expectType<wrpc.ClientMeta>(serverContext.meta);
expectType<Promise<unknown>>(serverClient.ready);
expectType<boolean>(
  serverClient.cancelStream({ id: 's', error: { message: 'Stream blob is no longer read', code: 499 } }),
);
// The peer's word on how far a stream this end sends may go.
expectType<void>(serverClient.paceStream({ id: 's', limit: 1 << 20 }));
expectType<number>(serverClient.streamHoldTimeout);
expectType<number>(serverClient.observerTimeout);
expectType<number>(serverClient.maxOutboundStreams);
expectType<wrpc.StreamLedger | null>(serverClient.ledger);

// context.callMeta: the per-call metadata bag, frozen-empty by default
expectType<Readonly<Record<string, unknown>>>(serverContext.callMeta);

// client.call(): the unscaffolded escape hatch — deliberately untyped
expectType<Promise<unknown>>(untyped.call('auth/signIn', { user: 'a' }));
expectType<Promise<unknown>>(untyped.call('orders/create', {}, { meta: { idem: 'k' } }));
// withMeta on a typed contract method keeps the parameters and the result
expectType<Promise<{ id: string }>>(typed.api.chat.send.withMeta({ idem: 'k' })({ text: 'hi' }));
// The connection-phase meta option, both forms
void wrpc.connect('ws://host', { meta: { v: '1.2.3' } });
void wrpc.connect('ws://host', { meta: async () => ({ v: '1.2.3' }) });
expectType<Promise<unknown>>(typed.call('auth.v1/signIn'));
// The authenticate and refresh hooks type-check in both spellings
void wrpc.connect('ws://host', {
  authenticate: async (client, info) => {
    expectType<boolean>(info.reconnected);
    expectType<number>(info.attempts);
    await client.call('auth/signIn');
  },
  refresh: async (client) => void (await client.call('auth/refresh')),
});
void wrpc.connect('ws://host', {
  refresh: { on: [401, 403], handler: async () => {} },
});

// Inference utilities, on the declared side...
expectType<{ text: string }>(null as unknown as wrpc.InferArgs<Contract['chat']['send']>);
expectType<{ id: string }>(null as unknown as wrpc.InferResult<Contract['chat']['send']>);
expectType<{ room: string }>(null as unknown as wrpc.InferArgs<Contract['chat']['onMessage']>);
expectType<{ text: string }>(null as unknown as wrpc.InferResult<Contract['chat']['onMessage']>);
// A zero-arg member takes `void`, NOT `unknown` — a zero-parameter function is
// assignable to a one-parameter target, so naive inference lands on `unknown`.
expectType<void>(null as unknown as wrpc.InferArgs<Contract['chat']['ping']>);
expectType<{ q: string } | undefined>(null as unknown as wrpc.InferArgs<Contract['chat']['find']>);
// ...and on the mapped side
expectType<{ room: string }>(null as unknown as wrpc.InferArgs<typeof typed.api.chat.onMessage>);
expectType<{ text: string }>(null as unknown as wrpc.InferResult<typeof typed.api.chat.onMessage>);

// A contract key named `on` is NOT mapped: a unit is an Emitter at runtime, so
// `api.chat.on` has to stay the listener registration. An optional one used to
// reduce the whole unit to `never` and break every member access on it.
interface WithOn {
  chat: {
    send(args: { text: string }): Promise<void>;
    on?: { typing: (data: unknown) => void };
  };
}
declare const withOn: WrpcClient<WithOn>;
expectType<Promise<void>>(withOn.api.chat.send({ text: 'x' }));
expectType<void>(withOn.api.chat.on('typing', () => {}));

// Stream surface
declare const readable: WrpcReadable;
expectType<Promise<void>>(readable.stop());
expectType<ArrayBufferView | undefined>(readable.pull());
expectType<Promise<ArrayBufferView | undefined>>(readable.push(new Uint8Array(1)));
expectType<Promise<void>>(readable.end());
expectType<number>(readable.bytesReceived);
expectType<boolean>(readable.consuming);
expectType<(Error & { code: number }) | null>(readable.error);
expectType<Error & { code: number }>(readable.fail('refused', 413));
expectType<((error: (Error & { code: number }) | null) => void) | null>(readable.onCancel);
readable.onCancel = (error) => void error?.code;
// Who tells the sender how far it may send, and by how much past the reader.
expectType<((limit: number) => void) | null>(readable.onPace);
expectType<((reach: number) => number) | null>(readable.window);
readable.onPace = (limit) => void limit.toFixed();
readable.window = () => 1 << 20;
readable.window = (reach) => Math.min(reach, 1 << 20);
expectType<number>(readable.promised);
expectType<boolean>(readable.behind());
expectType<boolean>(readable.behind(65536));
// What its connection's streams have queued, where the carrier can pause.
expectType<wrpc.StreamLedger | null>(readable.ledger);
if (readable.ledger) {
  expectType<number>(readable.ledger.readers + readable.ledger.unread);
  expectType<Set<wrpc.WrpcReadable>>(readable.ledger.waiting);
}
// The wait for room: how many chunks are in it, and how many may be.
expectType<number>(readable.waiting);
expectType<number>(readable.maxWaiting);
readable.maxWaiting = 0;
readable.maxWaiting = Infinity;
expectType<Promise<void>>(readable.terminate());
expectType<Promise<void>>(readable.terminate('Larger than your plan allows', 413));
declare const writable: WrpcWritable;
expectType<boolean>(writable.write(new Uint8Array(1)));
expectType<boolean>(writable.closed);
expectType<Promise<boolean>>(writable.writeAll(new Uint8Array(1)));
expectType<Promise<boolean>>(writable.writeAll(Buffer.alloc(1), 16 * 1024));
expectType<(Error & { code: number }) | null>(writable.error);
expectType<void>(writable.cancel(Object.assign(new Error('refused'), { code: 413 })));
expectType<void>(writable.pace(1 << 20));
expectType<boolean>(writable.stalled());
expectType<boolean>(writable.stalled(300_000));
expectType<number>(writable.stuck);
expectType<void>(writable.cancel(Object.assign(new Error('held'), { code: 408 }), 'stalled'));
expectError(writable.cancel(Object.assign(new Error('held'), { code: 408 }), 'gone'));
expectType<WrpcWritable>(
  new wrpc.WrpcWritable('id', 'blob', 1, writable.transport, null, new Map<string, WrpcWritable>()),
);

// error.details: optional wire field on WrpcError and ask errors
declare const wrpcError: wrpc.WrpcError;
expectAssignable<unknown>(wrpcError.details);
expectAssignable<wrpc.WrpcError>(new wrpc.WrpcError('x', { code: 400, details: { issues: [] } }));
expectAssignable<wrpc.WrpcError>(new wrpc.WrpcError('x', { code: 503, expose: true, cause: new Error('y') }));
expectType<'WrpcError'>(wrpcError.name);
expectError(new wrpc.WrpcError({ message: 'x', code: 400 }));

// Every class takes (message, options), as Error does
expectType<'ALX_ERR_CONFIG'>(new wrpc.ConfigError('x', { cause: wrpcError }).code);
expectType<'ALX_ERR_ARGUMENT'>(new wrpc.ArgumentError('x').code);
// What is gone, what a peer broke, what a carrier gave up on
expectType<wrpc.ClosedErrorCode>(new wrpc.ClosedError('x').code);
expectAssignable<wrpc.ClosedError>(new wrpc.ClosedError('x', { code: 'ALX_ERR_ABORTED', cause: wrpcError }));
expectError(new wrpc.ClosedError('x', { code: 'ALX_ERR_PROTOCOL' }));
expectType<'ALX_ERR_PROTOCOL'>(new wrpc.ProtocolError('x').code);
expectType<wrpc.TransportErrorCode>(new wrpc.TransportError('x', { code: 'ALX_ERR_TIMEOUT' }).code);
expectAssignable<wrpc.ErrorCode>('ALX_ERR_QUEUE_FULL');

// Declarative REST: http + fastify-shaped schema on a procedure
const mapped = wrpc.procedure({
  access: 'public',
  http: { method: 'POST', path: '/projects/:orgId', status: 201 },
  schema: {
    params: { type: 'object' },
    query: { type: 'object' },
    response: { 201: { type: 'object' }, 500: false },
    tags: ['Projects'],
  },
  handler: async (_context, args) => args,
});
expectType<wrpc.HttpRoute | null>(mapped.http);
expectType<wrpc.ProcedureSchema | null>(mapped.schema);
expectType<wrpc.ProcedureSchema>(wrpc.effectiveSchema(mapped));
expectType<boolean>(router.hasRestRoutes);
const matched = router.matchRest('POST', ['projects', '42']);
if (matched && 'proc' in matched) {
  expectType<Record<string, string>>(matched.params);
  expectType<wrpc.HttpRoute>(matched.http);
}
expectType<Array<{ unitKey: string; methodName: string; proc: wrpc.Procedure; http: wrpc.HttpRoute }>>(
  router.restRoutes(),
);
expectAssignable<wrpc.RpcServerOptions>({ router, querystring: { parse: (text) => ({ text }) } });

// Injected compilers, at every level (fastify's names and shapes)
expectAssignable<wrpc.SettingsLevel>({
  validatorCompiler: { compile: (schema) => (value) => Boolean(schema && value) },
  serializerCompiler: { compile: () => (value) => JSON.stringify(value) },
});
expectAssignable<wrpc.SettingsLevel>({
  validatorCompiler:
    ({ schema, httpPart }) =>
    (value) => ({ value: { schema, httpPart, value } }),
  serializerCompiler:
    ({ httpStatus }) =>
    (value) =>
      `${httpStatus}:${JSON.stringify(value)}`,
  validation: { input: true, output: false },
  serializer: false,
});
expectError(wrpc.defineRouter({}, { validation: { ajv: { compile: () => () => true } } }));
wrpc.defineRouter({}, { strict: true, validatorCompiler: { compile: () => () => true } });
// A validator may answer later: its verdict as a promise.
wrpc.defineRouter({}, { validatorCompiler: () => async () => ({ error: new Error('no') }) });
wrpc.defineRouter({}, { validatorCompiler: { compile: () => async () => true } });
const compiledRouter = wrpc.defineRouter(
  { unit: { serializer: false, validation: { output: true }, m: async () => 1 } },
  { validatorCompiler: { compile: () => () => true } },
);
expectType<wrpc.CompiledArtifacts | null>(compiledRouter.compiledFor(mapped));
expectType<wrpc.ResolvedSettings>(compiledRouter.settingsFor(mapped));
expectType<((value: unknown) => string) | null>(compiledRouter.eventSerializer('chat/message'));
expectType<wrpc.Router>(compiledRouter.bindHost({ hooks: { preParsing: async () => undefined } }));
expectType<boolean>(compiledRouter.hasSerializers);
// A transport built by hand writes what the Serialization stage made of a payload.
expectType<string | Uint8Array>(
  wrpc.packetText({ codec: null }, { type: 'callback', id: '1' }, { field: 'result', payload: '1', projected: false }),
);
wrpc.defineRouter({
  chat: {
    emits: {
      message: { data: { text: 'string' }, schema: { data: { type: 'object' } }, serializer: true },
    },
    send: async () => 1,
  },
});
wrpc.procedure({ handler: async () => 1, validation: { input: false }, preParsing: async () => undefined });
// onSend is handed the payload the Serialization stage wrote, and may replace it.
wrpc.defineRouter(
  {},
  {
    hooks: {
      onSend: async (_context, head, payload, extra) => {
        expectType<string | number | null>(head.id);
        expectType<number | undefined>(head.error?.code);
        // The result is the payload, not a field of the head.
        expectError(head.result);
        expectType<string | Uint8Array | undefined>(payload);
        expectType<'args' | 'body' | 'data' | 'result' | 'error'>(extra.part);
        return typeof payload === 'string' ? payload : undefined;
      },
      onRequest: (context, head, extra) => {
        expectType<string>(head.method);
        expectType<'handler' | 'caller'>(context.role);
        // The args are the carrier's and the stage's: behind `extra`.
        expectError(head.args);
        expectError((extra.args = 1));
      },
      preParsing: (_context, raw) => {
        expectType<string | Uint8Array | null>(raw);
        return raw;
      },
      onRequestAbort: (_context, head) => void head.error?.code,
    },
    queueBefore: 'preValidation',
  },
);
expectError(wrpc.defineRouter({}, { hooks: { preParsing: () => ({ parsed: true }) } }));
expectError(wrpc.defineRouter({}, { queueBefore: 'validation' }));
// `false` takes a phase back, at a unit and a procedure only.
expectAssignable<wrpc.UnitHooks>({ onRequest: false, preHandler: [false, hook] });
expectAssignable<wrpc.ProcedureOptions>({ handler: async () => null, onRequest: false, onSend: async () => '1' });
expectError<wrpc.RouterHooks>({ onRequest: false });
wrpc.procedure({ handler: async () => 1, queue: { concurrency: 1, before: 'handler' } });
expectAssignable<wrpc.RpcServerOptions>({ router, eventOrder: 'event', queueBefore: 'handler' });
expectAssignable<wrpc.RpcServerOptions>({
  router,
  eventOrder: { in: (name) => name, limit: 10, bytes: 1_048_576, drop: 'old' },
});
expectError<wrpc.RpcServerOptions>({ router, eventOrder: { bytes: '1mb' } });
expectError<wrpc.RpcServerOptions>({ router, eventOrder: { out: 'all' } });
expectAssignable<wrpc.RpcServerOptions>({ router, introspection: { access: 'session', schemas: false } });
expectAssignable<wrpc.RpcServerOptions>({
  router,
  validatorCompiler: { compile: () => () => true },
  validation: { output: true },
  hooks: { onRequest: async () => undefined },
});

// Client options: pluggable querystring + injected pre-validation
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({
  querystring: { stringify: (query: object) => String(query) },
  validatorCompiler: { compile: () => () => true },
});
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({
  serializerCompiler:
    ({ schema }) =>
    (value) =>
      JSON.stringify({ schema, value }),
  validation: { input: false, output: true },
});

// Transport fallback list
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({
  transport: [wrpc.ClientWsTransport, wrpc.ClientHttpTransport],
});
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ transport: wrpc.ClientHttpTransport });
// A name, which is what a transport was before 5.0
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ transport: 'http' });
expectError<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ transport: ['ws', 'http'] });
// An application's own: whatever has the four methods
class OwnTransport {
  static readonly kind = 'own';
  async open(): Promise<void> {}
  close(): void {}
  write(data: string): boolean {
    return data.length > 0;
  }
  on(): void {}
}
expectAssignable<wrpc.ClientTransportClass>(OwnTransport);
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({ transport: [OwnTransport, wrpc.ClientWsTransport] });
expectError<wrpc.ClientTransportClass>(class {});

// Wire codec
expectAssignable<wrpc.WrpcCodec>({ encode: (packet) => JSON.stringify(packet), decode: (text) => JSON.parse(text) });
expectAssignable<wrpc.RpcServerOptions>({
  router,
  codec: { encode: () => '', decode: () => ({}), contentType: 'application/x-toy' },
});
expectType<boolean>(wrpc.isCodec({}));
// codec.rest: the REST body codec — binary allowed, rest-only codecs valid
expectAssignable<wrpc.WrpcRestCodec>({
  encode: (value) => new Uint8Array([1]),
  decode: (body) => body,
  contentType: 'application/msgpack',
});
expectAssignable<wrpc.WrpcCodec>({ rest: { encode: () => new Uint8Array(), decode: () => null } });
expectAssignable<wrpc.WrpcCodec>({
  encode: () => '',
  decode: () => ({}),
  rest: { encode: () => '', decode: () => null },
});
expectError<wrpc.WrpcCodec>({ rest: { encode: () => new Uint8Array() } }); // decode required
expectAssignable<wrpc.RpcServerOptions>({
  router,
  codec: { rest: { encode: () => new Uint8Array(), decode: () => null, contentType: 'application/msgpack' } },
});
expectAssignable<Parameters<typeof wrpc.WrpcClient.connect>[1]>({
  codec: { rest: { encode: () => new Uint8Array(), decode: () => null } },
});
declare const rpcForCodec: RpcServer;
expectType<wrpc.WrpcCodec | wrpc.WrpcNegotiatedCodec | null>(rpcForCodec.codec);

// Phase-5 surface: cluster hardening, rooms linger, SSE address seam
expectAssignable<wrpc.RpcServerOptions>({
  router,
  cluster: { rooms: ['lobby'], maxFetch: 500, secret: 's', presenceInterval: 10_000 },
  rooms: { linger: 2000 },
});
expectAssignable<wrpc.RpcServerOptions>({ router, cluster: false });
// Replay protection under `secret`: the two modes, and the clock window.
expectAssignable<wrpc.RpcServerOptions>({ router, cluster: { secret: 's', replay: 'accept', maxSkew: 5_000 } });
expectError<wrpc.RpcServerOptions>({ router, cluster: { secret: 's', replay: 'lenient' } });
expectAssignable<wrpc.ClusterOptions>({ rooms: /^topic:/ });
expectAssignable<wrpc.ClusterOptions>({ rooms: (room: string) => room.startsWith('t:') });
expectError<wrpc.ClusterOptions>({ rooms: 42 });
declare const clusterTyped: wrpc.Cluster;
expectType<boolean>(clusterTyped.healthy);
void clusterTyped.fetchClients({}).then((clients) => {
  expectType<boolean | undefined>(clients.truncated);
  return undefined;
});
declare const rpcTyped: wrpc.RpcServer;
expectType<boolean>(rpcTyped.healthy);

// Typed events: the reserved `events` (server -> client) and `sends`
// (client -> server) contract keys — declarations only, no runtime bytes.
interface EventfulContract {
  chat: {
    send(args: { text: string }): Promise<{ id: string }>;
    events: {
      message: (data: { text: string; from: string }) => void;
      confirm: (data: { id: string }) => boolean;
      plain: { n: number }; // payload form, fire-and-forget
    };
    sends: { typing: { on: boolean } };
  };
  bare: {
    hello(): Promise<string>;
  };
}
declare const eventfulClient: WrpcClient<EventfulContract>;

// The unit emitter is narrowed to the declared names and payloads
eventfulClient.api.chat.on('message', (data) => {
  expectType<{ text: string; from: string }>(data);
});
eventfulClient.api.chat.once('plain', (data) => {
  expectType<{ n: number }>(data);
});
expectError(eventfulClient.api.chat.on('nonsense', () => {}));
// `events`/`sends` are declarations, never callable members
expectError(eventfulClient.api.chat.events);
expectError(eventfulClient.api.chat.sends);
// A unit without `events` keeps the loose Emitter it always had
eventfulClient.api.bare.on('anything', (value) => void value);

// sendEvent is keyed on the declared `sends` names…
expectType<void>(eventfulClient.sendEvent('chat/typing', { on: true }));
expectError(eventfulClient.sendEvent('chat/typing', { on: 'yes' }));
// …while undeclared names stay allowed (string & {}) with unknown data
expectType<void>(eventfulClient.sendEvent('elsewhere/custom', { any: 1 }));

// respond is typed by the `events` function form: payload in, answer out
eventfulClient.respond('chat/confirm', (data) => {
  expectType<{ id: string }>(data);
  return true;
});
expectError(eventfulClient.respond('chat/confirm', (data: { id: string }) => 'not-a-boolean'));

// The meta/headers options that shipped without their tsd halves
void wrpc.connect('ws://host', { headers: { 'x-app-version': '1.2.3' } });
void wrpc.connect('ws://host', { headers: async () => ({ authorization: 'Bearer x' }) });
void wrpc.connect('ws://host', { metaFormat: 'prefixed' });
void wrpc.connect('ws://host', { metaFormat: 'json' });
expectError(wrpc.connect('ws://host', { metaFormat: 'base64' }));
// carrier: how the declared bags leave on the ws handshake.
void wrpc.connect('ws://host', { carrier: 'auto' });
void wrpc.connect('ws://host', { carrier: 'protocol', headers: { 'x-tenant': 'acme' } });
void wrpc.connect('ws://host', { carrier: 'query', protocols: [] });
expectError(wrpc.connect('ws://host', { carrier: 'headers' }));
expectAssignable<wrpc.RpcServerOptions>({ router, metaMaxBytes: 4096, cors: { metaHeaders: ['userId', 'tenantId'] } });
expectError<wrpc.RpcServerOptions>({ router, cors: { metaHeaders: 'userId' } });
expectError<wrpc.RpcServerOptions>({ router, metaMaxBytes: '4k' });

// REST response seam and cache policy.
declare const restCtx: wrpc.Context;
expectType<wrpc.HttpReply | null>(restCtx.http);
if (restCtx.http) {
  expectType<string>(restCtx.http.method);
  restCtx.http.setHeader('X-Trace', 'abc');
  restCtx.http.status(202);
}
wrpc.procedure({
  access: 'public',
  http: {
    method: 'GET',
    path: '/pub',
    headers: { 'X-Static': '1' },
    cache: { maxAge: 60, public: true, staleWhileRevalidate: 30, etag: false },
  },
  handler: async () => 1,
});
expectError(
  wrpc.procedure({
    access: 'public',
    http: { method: 'GET', path: '/pub', cache: { maxAge: '60' } },
    handler: async () => 1,
  }),
);

// The structural OTel views exist so a real SDK is assignable without wrpc
// depending on @opentelemetry/api. Both of these once failed: a real
// `Tracer` was rejected because `WrpcSpan.addEvent` was declared narrower
// than the article it describes, and a tracer implementing only the
// parented `startActiveSpan` — the overload wrpc calls when the arity
// allows — had no declaration to match.
expectAssignable<wrpc.WrpcTracer>(otelTrace.getTracer('tsd'));
expectAssignable<wrpc.WrpcTracer>({
  startActiveSpan<T>(_name: string, _options: unknown, _parent: unknown, fn: (span: wrpc.WrpcSpan) => T): T {
    return fn({ end() {} });
  },
});
expectAssignable<wrpc.WrpcTelemetryOptions>({ tracer: otelTrace.getTracer('tsd') });

// readHandshake: what a verifyClient gate reads the declared bags through —
// a node IncomingMessage and the uws look-alike both satisfy the request.
declare const upgradeRequest: import('node:http').IncomingMessage;
expectType<wrpc.DeclaredHandshake>(wrpc.readHandshake(upgradeRequest));
expectType<wrpc.DeclaredHandshake>(wrpc.readHandshake({ url: '/api', headers: {} }, { metaMaxBytes: 4096 }));
expectType<string | Array<string> | undefined>(wrpc.readHandshake(upgradeRequest).headers['x-app-version']);
expectError(wrpc.readHandshake(upgradeRequest, { metaMaxBytes: '4096' }));

// How a client transport carries `options.encryption`: the static the client
// checks before anything opens, and the field a session transport sets.
expectType<boolean | 'request' | 'keys' | undefined>(wrpc.ClientWsTransport.encrypts);
expectAssignable<object | null | undefined>(clientWs.encryption);

// The protocol revision of a connection, on both ends and on the server.
{
  const client = {} as WrpcClient;
  expectType<1 | 2>(client.revision);
  expectType<boolean>(client.pacing);
  client.on('rooms-left', (left) => {
    expectType<wrpc.RoomsLeft>(left);
    expectType<Array<string>>(left.rooms);
  });
  const rpc = {} as RpcServer;
  expectType<1 | 2>(rpc.revision);
  const peer = {} as Client;
  expectType<1 | 2>(peer.revision);
  expectType<boolean>(peer.attachments);
}

// The errors a program's own mistakes are thrown as: TypeErrors with a string code.
declare const configError: ConfigError;
expectType<'ALX_ERR_CONFIG'>(configError.code);
expectAssignable<TypeError>(configError);
expectType<'ALX_ERR_ARGUMENT'>(new ArgumentError('x', { cause: configError }).code);
expectAssignable<ErrorCode>(configError.code);

// Per-call auth: one base policy, each level extending it with its own fields
{
  const preAuthorize: wrpc.PreAuthorizeFunction = async (context, principal, authz, extra) =>
    principal.id === 'a' && authz !== null && extra.args !== undefined;
  const authorize: wrpc.AuthorizeFunction = async (context, principal, authz, args, extra) => {
    context.state.owner = principal.id;
    return args.id === principal.id && extra.via === 'packet';
  };
  const authenticate: wrpc.AuthenticateFunction = async (context, { principal }) =>
    principal ? { ...principal, expiresAt: Date.now() + 1000 } : null;
  const guarded = wrpc.defineRouter(
    {
      patient: {
        auth: { authz: { resource: 'patient' }, merge: 'compose' },
        update: wrpc.procedure({ auth: { authz: { action: 'update' }, preAuthorize }, handler: async () => 'ok' }),
        ping: wrpc.procedure({ auth: false, handler: async () => 'pong' }),
      },
    },
    { auth: { authenticate, revalidate: 'call' } },
  );
  expectAssignable<wrpc.RpcServerOptions>({
    router: guarded,
    auth: {
      preAuthorize,
      authorize,
      afterQueue: { maxAge: 'revalidate' },
      revalidate: 30_000,
      revocation: 'broadcast',
      challenge: 'Bearer',
      maxCredentialBytes: 4096,
    },
    introspection: { authz: true },
  });
  expectAssignable<wrpc.RpcServerOptions>({ router: guarded, auth: true });
  // A field of another level is not part of that level's type.
  expectError(wrpc.procedure({ auth: { revocation: 'local' }, handler: async () => 'x' }));
  expectError<wrpc.ServerAuth>({ authz: { action: 'read' } });
  expectType<wrpc.Principal | null>(({} as wrpc.Context).principal);
  const watch = ({} as wrpc.Context).watch((principal) => expectType<wrpc.Principal>(principal));
  expectType<wrpc.IdentityWatch>(watch);
  expectType<AbortSignal>(watch.signal);
  expectType<void>(watch.release());
  expectType<wrpc.IdentityWatch>(({} as wrpc.Client).watchIdentity({} as wrpc.Context));
  expectError(({} as wrpc.Context).watch('soon'));
  expectType<wrpc.AuthGate | null>(({} as wrpc.RpcServer).authGate);
  expectType<Promise<{ checked: number }>>(({} as wrpc.RpcServer).recheck({ subject: 'u1' }));
  expectError(({} as wrpc.RpcServer).recheck({ token: 't' }));
  expectType<ReadonlyArray<wrpc.PreAuthorizeFunction>>(({} as wrpc.EffectiveAuthPolicy).preAuthorize);
  expectType<ReadonlyArray<wrpc.AuthorizeFunction>>(({} as wrpc.EffectiveAuthPolicy).authorize);
  expectAssignable<wrpc.ServerAuth>({ authorize: false, preAuthorize: false, afterQueue: false });
  expectError<wrpc.ServerAuth>({ afterQueue: true });
  expectError<wrpc.ServerAuth>({ afterQueue: { recheck: 'always' } });
  wrpc.procedure({ queue: { concurrency: 1, before: 'authorize' }, handler: async () => 1 });
  expectError(wrpc.procedure({ queue: { concurrency: 1, before: 'access' }, handler: async () => 1 }));
  // The router keeps what was written and checks nothing; the gate does.
  for (const { label, levels } of guarded.authLevels()) {
    expectType<string>(label);
    expectType<'router' | 'unit' | 'procedure'>(levels[0]!.level);
  }
  expectError(guarded.checkAuthz());
  const gate = ({} as wrpc.RpcServer).authGate!;
  expectType<void>(gate.checkAuthz(guarded));
  guarded.introspect(null, { authz: (proc) => gate.authzOf(guarded, proc) });
  expectError(guarded.introspect(null, { authz: true }));
  expectType<wrpc.ProcedureAuth | boolean | null>(wrpc.procedure({ auth: true, handler: async () => 1 }).auth);
  // A revocation answers how many rows went, or that the store cannot say.
  expectType<Promise<{ rows: number | null }>>(({} as wrpc.RpcServer).revoke({ subject: 'u1', except: 'token' }));
  expectError(({} as wrpc.RpcServer).revoke({ except: 'token' }));
  expectAssignable<wrpc.SessionStore>({
    get: async () => null,
    set: async (_token, _data, options) => void options?.subject,
    delete: async () => {},
    deleteBySubject: async (subject: string, exceptToken?: string) => (subject === exceptToken ? 0 : 1),
  });
}

// The client's half of per-call auth: refresh outcomes, sign-out, the advisory pre-check
{
  expectAssignable<wrpc.WrpcClientOptions>({
    refresh: {
      handler: async () => {},
      fatal: [401],
      retry: { attempts: 3, minDelay: 100 },
      cooldown: 0,
      onExhausted: 'signOut',
    },
    signOut: 'close',
    onSignOut: async (client: WrpcClient, info: wrpc.SignOutInfo) => void info.reason,
    preAuthorize: (context, principal, authz, extra) => context.role === 'caller' && extra.args.id === principal?.id,
    authorize: async (context, principal, authz, args) => (args.known ? true : undefined),
    principal: async () => ({ id: 'u1' }),
  });
  // One function for both ends, and for a cluster ask.
  const preAuthorize: wrpc.PreAuthorizeFunction<wrpc.RightsContext> = (context, principal, authz, extra) =>
    extra.args.id === principal.id;
  const authorize: wrpc.AuthorizeFunction<wrpc.RightsContext> = async (context, principal, authz, args) => {
    context.state.record = args.id;
    return context.method !== null && principal.id === args.id;
  };
  expectAssignable<wrpc.ServerAuth>({ preAuthorize, authorize });
  expectAssignable<wrpc.WrpcClientOptions>({ preAuthorize, authorize, principal: { id: 'u1' } });
  expectAssignable<wrpc.WrpcClientOptions>({ principal: () => null });
  expectError<wrpc.WrpcClientOptions>({ authorize: true });
  expectError<wrpc.WrpcClientOptions>({ principal: 'u1' });
  expectAssignable<wrpc.RightsContext>({} as wrpc.Context);
  expectAssignable<wrpc.RightsContext>({} as wrpc.ClientHookContext);
  expectAssignable<wrpc.WrpcClientOptions>({ refresh: { handler: async () => {}, retry: false } });
  expectAssignable<wrpc.WrpcClientOptions>({ retry: { attempts: Infinity, on: [503] } });
  // A call is left out of the policy, or has the client's: no policy of its own.
  expectAssignable<wrpc.CallOptions>({ retry: false });
  expectError<wrpc.CallOptions>({ retry: true });
  expectError<wrpc.CallOptions>({ retry: { attempts: 5 } });
  expectError<wrpc.WrpcClientOptions>({ signOut: 'logout' });
  expectType<boolean>(({} as WrpcClient).signedOut);
  expectType<Promise<void>>(({} as WrpcClient).reauthenticate());
}

// A client's hooks: the phases of a server's, and one function for both ends
declare const hookedClient: WrpcClient;
expectType<WrpcClient>(
  hookedClient.addHook('onRequest', async (context, head) => {
    expectType<'caller' | 'handler'>(context.role);
    expectType<number>(context.attempt);
    expectType<'call' | 'subscribe' | 'event'>(head.type);
  }),
);
hookedClient.addHook('onConnect', async (client, { reconnected }) => {
  expectType<boolean>(reconnected);
  await client.call('app/config');
});
expectError(hookedClient.addHook('onRequets', async () => {}));
expectError(hookedClient.addHook('onSend', async () => 1));
expectAssignable<WrpcClientOptions>({
  hooks: defineHooks({
    onSend: [(_context, _head, payload) => (typeof payload === 'string' ? payload : undefined)],
    preParsing: async (_context, raw) => raw,
    onDisconnect: (_client, { reconnecting }) => reconnecting,
  }),
  eventOrder: { in: 'event', out: (name) => (name === 'cursor/move' ? null : name), limit: 10, drop: 'old' },
});
expectError<WrpcClientOptions>({ eventOrder: { drop: 'newest' } });
const bothEnds = async (context: { role: string; method: string | null }) => void [context.role, context.method];
expectAssignable<WrpcClientOptions>({ hooks: defineHooks({ onRequest: bothEnds }) });
expectAssignable<wrpc.RpcServerOptions>({ router, hooks: { onRequest: bothEnds } });
