import type { IncomingMessage } from 'node:http';
import type { Engine, EngineAttachOptions } from '../engine/index.js';
import type { Context, HttpRoute, Procedure, RpcServer, RpcServerOptions, WrpcLogger } from '../../index.js';
import type { UwsApp } from './uws.js';

/**
 * Minimal structural view of the fastify instance the plugin needs. Typed
 * this way so `fastify` stays a devDependency-only type: the plugin never
 * imports it at runtime.
 */
export interface FastifyLike {
  server: unknown;
  /**
   * fastify's logger, used as the core's logger when `logger` is not passed.
   * fastify's default is a pino, which the core detects as structured and
   * calls natively — no adaptation in between.
   */
  log?: WrpcLogger;
  /**
   * Loosely typed on purpose: fastify's own RouteOptions is generic over the
   * server/request/reply/schema quintet, so a concrete parameter type here
   * would stop real FastifyInstance values from matching this view.
   */
  route(options: any): unknown;
  decorate(name: string, value: unknown): unknown;
  decorateRequest(name: string, value: any): unknown;
  hasDecorator(name: string): boolean;
  /** fastify's own request listener: a handshake is dispatched through it. */
  routing(request: any, response: any): void;
  addHook(name: string, hook: (...args: any[]) => unknown): unknown;
  /** Dispatches through the route pipeline: a mirrored route, a handshake no node request stands for. */
  inject(options: any): Promise<any>;
}

/** The route of a handshake: fastify's own hooks, loosely typed as FastifyLike is. */
export interface HandshakeRoute {
  onRequest?: any;
  preParsing?: any;
  preValidation?: any;
  preHandler?: any;
  onSend?: any;
  onResponse?: any;
  onError?: any;
  config?: Record<string, unknown>;
}

/** A declared REST route, as the options of `rest` are asked about it. */
export interface RestRouteInfo {
  readonly unit: string;
  readonly method: string;
  readonly procedure: Procedure;
  readonly http: HttpRoute;
}

/** fastify hooks of a route `rest.lifecycle: 'fastify'` runs. */
export interface RestHooks extends Omit<HandshakeRoute, 'config'> {
  preSerialization?: any;
  onTimeout?: any;
  onRequestAbort?: any;
}

/**
 * Declared REST routes without wRPC — the way out when its lifecycle is
 * what broke. `'fastify'`: fastify runs the route alone and calls the
 * handler itself; `access`, the session, `input`, `output`, `queue`,
 * `timeout`, wRPC's hooks and its telemetry do not hold there. The rights of
 * a policy (`preAuthorize`, `authorize`) do, for the principal `context`
 * answers.
 */
export interface RestOptions {
  /**
   * Whose lifecycle a route runs: `'wrpc'` (default), `'fastify'`, or a
   * function asked for every request, before any hook, with the raw node
   * request. One that throws, or answers neither, is `'wrpc'`.
   */
  lifecycle?: 'wrpc' | 'fastify' | ((route: RestRouteInfo, raw: IncomingMessage) => 'wrpc' | 'fastify');
  /** The hooks of the `'fastify'` mode alone: its guards. */
  hooks?: RestHooks | ((route: RestRouteInfo) => RestHooks | null | undefined);
  /**
   * Laid over the context a handler gets there, which has no session, client
   * or principal. Its `principal` is whose rights are asked: required where a
   * procedure asks any, and a caller without one is a 403.
   */
  context?: (request: any, reply: any) => object | Promise<object>;
  /**
   * A procedure that is not public, with no guard in `hooks`, is refused
   * when the plugin is registered; `true`: said at warn instead, for an
   * application whose own hooks guard it (`request.routeOptions.config.wrpc.lifecycle`).
   */
  unguarded?: boolean;
  /**
   * `false`: the rights of a policy are not asked in the `'fastify'` mode —
   * for an application whose `hooks` ask them — and a warning says of which
   * procedures when the plugin is registered. Default true.
   */
  authorize?: boolean;
}

export interface WrpcFastifyOptions extends Partial<RpcServerOptions> {
  /**
   * Reuse an existing core instead of constructing one from `router`. Its
   * options are said to it: one beside it is a `ConfigError`, but for `cors`
   * (the origins of an upgrade; the core's own hold without it) and
   * `querystring`.
   */
  rpc?: RpcServer;
  /** Skips backend detection. */
  engine?: Engine;
  /**
   * Milliseconds calls in flight get to finish in when fastify closes (new
   * ones answer 503 meanwhile), before every open socket is told 1001 and
   * the clients are evicted — `Server#close({ drain })`. Default 0.
   */
  drain?: number;
  /**
   * Forwarded to the engine's attach() (protocols, verifyClient, ...).
   * `path` is the ONE address a WebSocket is accepted at — `basePath` by
   * default; its upgrade is a GET of that route, through the application's
   * hooks.
   */
  ws?: Omit<EngineAttachOptions, 'server'>;
  /**
   * `path`: the route whose hooks a WebTransport session's CONNECT passes,
   * where they are not the WebSocket's. Where a client connects to is the
   * HTTP/3 server's own (`acceptSessions`).
   */
  wt?: { path?: string };
  /**
   * What the application adds to the route of a handshake: fastify hooks and
   * a `config`. A function is asked per transport. Which one a request came
   * by is `request.wrpc.transport`.
   */
  handshake?: HandshakeRoute | ((transport: 'ws' | 'wt') => HandshakeRoute | null | undefined);
  /**
   * Per-route `bodyLimit` for the RPC routes. Unlike the express and uws
   * adapters this plugin never reads the request stream — fastify parses the
   * body, so its own `bodyLimit` (1 MiB by default) already guards these
   * routes and answers `413 FST_ERR_CTP_BODY_TOO_LARGE`. Set this only to
   * narrow that limit; leaving it unset keeps the app's own.
   */
  maxBodySize?: number;
  /** Declared REST routes without wRPC's lifecycle, always or behind a switch. */
  rest?: RestOptions;
  /** Mirror the app's own routes as wrpc procedures; `true` takes defaults. */
  mirror?: MirrorOptions | boolean;
  /**
   * Error format on delegated REST routes: 'wrpc' (default) answers the wire
   * error object `{ message, code, details? }`; 'app' leaves errors to the
   * app's own fastify error handling.
   */
  restErrors?: 'wrpc' | 'app';
  /**
   * Whose compilers a delegated REST route runs: 'wrpc' (default) — the
   * `validatorCompiler`/`serializerCompiler` its procedure's levels resolve
   * to, and without a serializer `JSON.stringify`, as on every other path —
   * or 'fastify', the instance's own ajv and fast-json-stringify. A string
   * for both, an object for each. `validation: { input: false }` and
   * `serializer: false` hold either way.
   */
  routeCompilers?: 'wrpc' | 'fastify' | { validator?: 'wrpc' | 'fastify'; serializer?: 'wrpc' | 'fastify' };
}

/**
 * Fastify plugin. Registers the RPC HTTP routes under `basePath` and
 * attaches a WebSocket engine chosen from what fastify runs on: a real
 * node http.Server gets the built-in engine, a fastify-uws server gets the
 * uWebSockets.js engine over the same app.
 *
 * Decorates the instance with `wrpc` (the RpcServer) and closes it on
 * fastify's `preClose` hook.
 */
export declare function wrpcFastify(fastify: FastifyLike, options?: WrpcFastifyOptions): Promise<void>;

/** A route as the mirror's filters and naming callbacks see it. */
export interface MirroredRoute {
  method: string;
  url: string;
  schema: object | null;
  config: Record<string, unknown>;
}

/**
 * Reverse engineering: existing fastify routes become wrpc procedures,
 * dispatched through `fastify.inject()` so the route's whole pipeline
 * (hooks, auth, validation, serialization) keeps running. Routes registered
 * AFTER the plugin are collected; per-route `config.wrpc` refines
 * (`{ unit, name }`) or opts out (`false`).
 */
export interface MirrorOptions {
  /** Extra filter on top of the defaults (own routes, HEAD/OPTIONS, wildcards). */
  include?(route: MirroredRoute): boolean;
  /** Overrides the default unit (the last static segment before the first param). */
  unit?(route: MirroredRoute): string | undefined;
  /** Overrides the reverse-REST default name (create/findAll/findById/...). */
  name?(route: MirroredRoute): string | undefined;
  /**
   * Maps the wrpc context into headers for the injected request (auth).
   * These always win over a header the caller sent under the same name.
   */
  headers?(context: Context): Record<string, string> | Promise<Record<string, string>>;
  /**
   * The header names a caller may pass to a mirrored procedure in
   * `args.headers` (`['x-request-id', 'accept-language']`). None by default:
   * the injected request arrives from inside the process, past whatever
   * strips client-supplied headers at the edge. Names the handshake never
   * lets a client declare (`cookie`, `host`, `x-forwarded-*`, …) are refused
   * here as well, listed or not.
   */
  allowHeaders?: Array<string>;
  /** Access level of the generated procedures. Default 'session'. */
  access?: 'public' | 'session';
}

/** Digs the uWebSockets.js app out of a fastify-uws server; null otherwise. */
export declare function findUwsApp(server: unknown): UwsApp | null;
