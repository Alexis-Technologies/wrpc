import { expectAssignable, expectError, expectType } from 'tsd';
import { connect, defineRouter, procedure, Server } from '../index.js';
import type { ClientHookContext, Context, RpcServerOptions, Router, WrpcClientOptions } from '../index.js';
import { defineHooks } from '../src/client/hooks.js';
import type { ClientHooks, DefinedHooks, RouterHooks } from '../src/client/hooks.js';
import type { PeerHostOptions } from '../src/webrtc/index.js';

declare const router: Router;

// Written in place, a hook has the types of the end it stands at
void connect('ws://host', {
  hooks: defineHooks({
    onRequest: (context, head) => {
      expectType<ClientHookContext>(context);
      expectType<string>(head.method);
    },
  }),
});
void new Server({
  router,
  hooks: defineHooks({ onRequest: (context) => void expectType<Context>(context) }),
});
defineRouter(
  { echo: { hi: procedure({ access: 'public', handler: async () => 'hi' }) } },
  { hooks: defineHooks({ preHandler: (context) => void expectType<Context>(context) }) },
);

// Written apart, whose it is may be said
const page = defineHooks<ClientHooks>({ onError: (context) => void expectType<ClientHookContext>(context) });
expectType<DefinedHooks<ClientHooks>>(page);
const host = defineHooks<RouterHooks>({ onError: (context) => void expectType<Context>(context) });
expectAssignable<RpcServerOptions>({ router, hooks: host });
expectAssignable<PeerHostOptions>({ router, hooks: host });
expectAssignable<WrpcClientOptions>({ hooks: page });

// One for both ends, and none at all
const shared = defineHooks({ onResponse: async (_context, head) => void head.id });
expectAssignable<WrpcClientOptions>({ hooks: shared });
expectAssignable<RpcServerOptions>({ router, hooks: shared });
expectAssignable<WrpcClientOptions>({ hooks: defineHooks(), preAuthorize: () => true });

// The bare phases are a server's alone
expectAssignable<RpcServerOptions>({ router, hooks: { onRequest: async () => {} } });
expectError<WrpcClientOptions>({ hooks: { onRequest: async () => {} } });
expectError(defineHooks({ onRequest: 1 }));
