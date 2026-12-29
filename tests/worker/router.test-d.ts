import { expectAssignable, expectError, expectType } from 'tsd';

import { WrpcClient } from '../../index.js';
import type { Client } from '../../index.js';
import { WrpcClientProxy } from '../../src/worker/index.js';
import { createEventLog, createRouterHost, defineRouter, procedure, tracked } from '../../src/worker/router.js';
import type { RouterHost, RouterHostOptions } from '../../src/worker/router.js';

const router = defineRouter({
  drafts: {
    save: procedure({ handler: async (context, draft: { text: string }) => draft.text.length }),
    changes: procedure({
      handler: async function* () {
        yield tracked('1', { id: 1 });
      },
    }),
  },
});

const host = createRouterHost(router, { trust: 'port', logger: false, maxCalls: 10 });
expectType<RouterHost>(host);
expectType<'none' | 'port'>(host.trust);
expectType<number>(host.broadcast('drafts/changed', { id: 1 }));
expectType<Set<Client>>(host.clients);
host.on('attach', (client: Client) => client.join('drafts'));
host.to('drafts').emit('drafts/changed', {});
createEventLog({ size: 10 });

expectAssignable<RouterHostOptions>({ introspection: { schemas: false }, auth: null, hooks: { onRequest: () => {} } });
expectError(createRouterHost(router, { trust: 'link' }));
expectError(createRouterHost(router, { codec: null }));
expectError(createRouterHost({ drafts: {} }));

expectType<WrpcClientProxy>(new WrpcClientProxy({ client: WrpcClient.start('wss://api.example.com'), router: host }));
expectType<WrpcClientProxy>(new WrpcClientProxy({ url: 'wss://api.example.com', router: host }));
expectError(new WrpcClientProxy({ router }));
