// @alexify/wrpc/auth/gate — the per-call auth gate (since 4.0).
//
// A host with `auth` builds one itself (RpcServer, Server, the adapters, a
// broker binding); a WebRTC PeerHost is handed one — `PeerHost({ router,
// auth: createAuthGate(policy) })` — so a page that never sets `auth` does
// not carry the checking.

import type { AuthGate, HostAuth, Router, ServerAuth, SessionManager } from '../rpc.js';

export interface AuthGateSettings {
  /** Which level the policy is: 'server' (RpcServer) or 'host' (PeerHost, a broker binding). Default 'server'. */
  level?: 'server' | 'host';
  /** What a ConfigError names. */
  label?: string;
  /** What `revalidate` and a packet credential ask; none on a host without a store. */
  sessions?: SessionManager | null;
  /** The gate of the server a host level stands under: its level goes on top. */
  parent?: AuthGate | null;
}

/** A gate from a host's `auth` option: `true`, `false` or an object of its level. */
export declare function createAuthGate(
  options: ServerAuth | HostAuth | boolean | null | undefined,
  settings?: AuthGateSettings,
): AuthGate;

/** True for what `createAuthGate` returns (structural). */
export declare function isAuthGate(value: unknown): value is AuthGate;

/**
 * What a host does with its `auth` option and its router: a gate when any
 * level said something — checked up front — and null when nothing did.
 */
export declare function gateFor(
  auth: ServerAuth | HostAuth | AuthGate | boolean | null | undefined,
  router: Router,
  settings?: AuthGateSettings,
): AuthGate | null;
