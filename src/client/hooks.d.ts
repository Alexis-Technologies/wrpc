// Types of `@alexify/wrpc/hooks`: one file for a page and for Node.

import type { ClientHooks, DefinedHooks } from '../client.js';
import type { RouterHooks } from '../rpc.js';

export type { ClientHooks, DefinedHooks, RouterHooks };

/** The phases of the lifecycle, whichever end they are for. */
export type HookPhases = {
  [Phase in keyof RouterHooks | keyof ClientHooks]?:
    | ((...args: Array<any>) => unknown)
    | Array<(...args: Array<any>) => unknown>;
};

/**
 * Lifecycle hooks for either end of a connection: the value of the `hooks`
 * option of `connect()`, `Server`, `RpcServer`, `PeerHost` and
 * `defineRouter()`. One may serve all of them — `context.role` says which end
 * a hook is called at. A client takes nothing else; a server takes the bare
 * phases too.
 *
 * ```js
 * import { defineHooks } from '@alexify/wrpc/hooks';
 *
 * const hooks = defineHooks({
 *   onError: (context, error) => context.log.warn({ err: error, method: context.method }),
 * });
 * const client = await connect(url, { hooks });
 * ```
 *
 * Written in place, a hook has the types of where it stands. Written apart,
 * say whose it is: `defineHooks<ClientHooks>({ … })` or
 * `defineHooks<RouterHooks>({ … })`.
 *
 * Without phases it is what `addHook()` and the rights of a client
 * (`preAuthorize`, `authorize`) need: `connect(url, { hooks: defineHooks() })`.
 */
export declare function defineHooks<Phases extends HookPhases>(phases?: Phases): DefinedHooks<Phases>;
