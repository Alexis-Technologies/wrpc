import { expectAssignable, expectError, expectType } from 'tsd';
import * as adapter from '../src/adapters/fastify.js';
import type { FastifyLike, WrpcFastifyOptions } from '../src/adapters/fastify.js';
import type { Engine } from '../src/engine/index.js';
import { defineRouter } from '../index.js';
import type { RpcServer, Router } from '../index.js';
import type { UwsApp } from '../src/adapters/uws.js';

declare const fastify: FastifyLike;
declare const router: Router;
declare const rpc: RpcServer;
declare const engine: Engine;

// The plugin is an async fastify plugin: (instance, options) => Promise<void>
expectType<Promise<void>>(adapter.wrpcFastify(fastify));
expectType<Promise<void>>(adapter.wrpcFastify(fastify, { router }));
expectAssignable<(instance: FastifyLike, options?: WrpcFastifyOptions) => Promise<void>>(adapter.wrpcFastify);
expectError(adapter.wrpcFastify());
expectError(adapter.wrpcFastify({}));

// A real fastify instance is what the plugin actually receives
declare const realFastify: import('fastify').FastifyInstance;
expectAssignable<FastifyLike>(realFastify);

// Options: the RpcServer surface plus the three adapter-specific knobs
expectAssignable<WrpcFastifyOptions>({});
expectAssignable<WrpcFastifyOptions>({ router });
expectAssignable<WrpcFastifyOptions>({
  router,
  sessions: { cookie: { name: 'sid', sameSite: 'Strict' }, generateToken: () => 'token' },
  cors: { origins: ['https://app.example'], credentials: true },
  basePath: '/rpc',
  logger: globalThis.console,
});
// `rpc` reuses an existing core, `engine` skips backend detection
expectAssignable<WrpcFastifyOptions>({ rpc });
expectAssignable<WrpcFastifyOptions>({ router, engine });
// `ws` is forwarded to the engine's attach() minus the server it never owns
expectAssignable<WrpcFastifyOptions>({
  router,
  ws: { path: '/ws', protocols: ['wrpc'], pingInterval: 5000, verifyClient: () => true },
});
declare const httpServer: import('node:http').Server;
expectError<WrpcFastifyOptions>({ router, ws: { server: httpServer } });
expectError<WrpcFastifyOptions>({ router: 'chat' });
expectError<WrpcFastifyOptions>({ router, basePath: 8000 });

// findUwsApp digs the uWebSockets.js app out of a fastify-uws server
expectType<UwsApp | null>(adapter.findUwsApp(realFastify.server));
expectType<UwsApp | null>(adapter.findUwsApp(null));
expectType<UwsApp | null>(adapter.findUwsApp({}));
expectError(adapter.findUwsApp());

// Mirror: existing routes as wrpc procedures
expectAssignable<WrpcFastifyOptions>({ router, mirror: true });
// The caller's headers pass by name only, and fastify's close drains
expectAssignable<WrpcFastifyOptions>({ router, drain: 5000, mirror: { allowHeaders: ['x-request-id'] } });
expectError<WrpcFastifyOptions>({ router, mirror: { allowHeaders: 'x-request-id' } });
expectError<WrpcFastifyOptions>({ router, drain: '5s' });
// Whose compilers a delegated route runs
expectAssignable<WrpcFastifyOptions>({ router, routeCompilers: 'fastify' });
expectAssignable<WrpcFastifyOptions>({ router, routeCompilers: { serializer: 'fastify' } });
expectError<WrpcFastifyOptions>({ router, routeCompilers: 'ajv' });
expectAssignable<WrpcFastifyOptions>({
  router,
  restErrors: 'app',
  mirror: {
    access: 'public',
    include: (route) => route.method !== 'GET',
    unit: (route) => (route.url.startsWith('/legacy') ? 'legacy' : undefined),
    name: () => undefined,
    headers: (context) => ({ authorization: `Bearer ${String(context.uuid)}` }),
  },
});

// An application names its own request once, and `context.request` is it.
declare module '../index.js' {
  interface HostRequest {
    user?: { id: string };
  }
}
defineRouter(
  {},
  {
    hooks: {
      preValidation: async (context) => {
        expectType<string | undefined>(context.request?.user?.id);
      },
    },
  },
);
expectAssignable<WrpcFastifyOptions>({
  router,
  ws: { path: '/ws' },
  wt: { path: '/wt' },
  handshake: { preValidation: async () => undefined, config: { public: true } },
});
expectAssignable<WrpcFastifyOptions>({
  router,
  handshake: (transport) => (transport === 'wt' ? null : { onRequest: [async () => undefined] }),
});
expectError<WrpcFastifyOptions>({ router, handshake: { handler: async () => undefined } });

// Declared routes without wRPC, and RPC switched off beside them
expectAssignable<WrpcFastifyOptions>({
  router,
  acceptRpc: () => false,
  rest: {
    lifecycle: (route, raw) => (route.unit === 'items' && raw.headers['x-canary'] ? 'fastify' : 'wrpc'),
    hooks: ({ procedure }) => (procedure.access === 'public' ? null : { preValidation: async () => undefined }),
    context: async (request) => ({ session: { state: { user: request.user } } }),
    unguarded: true,
  },
});
expectError<WrpcFastifyOptions>({ router, rest: { lifecycle: 'none' } });
expectError<WrpcFastifyOptions>({ router, rest: { hooks: { handler: async () => undefined } } });
expectError<WrpcFastifyOptions>({ router, acceptRpc: 'no' });
