import { expectAssignable, expectType } from 'tsd';
import { createAuthGate, gateFor, isAuthGate } from '../../src/auth/gate.js';
import { defineRouter, procedure } from '../../index.js';
import type { AuthGate } from '../../index.js';

const gate = createAuthGate(
  { preAuthorize: async () => true, revalidate: 'call' },
  { level: 'host', label: 'PeerHost' },
);
expectType<AuthGate>(gate);
expectType<AuthGate>(gate.prepare(defineRouter({ doc: { read: procedure({ auth: true, handler: async () => 1 }) } })));
expectType<string | null>(gate.challenge);
expectType<boolean>(isAuthGate(gate));
expectAssignable<AuthGate | null>(gateFor(undefined, defineRouter({})));
expectAssignable<AuthGate>(createAuthGate(true));
