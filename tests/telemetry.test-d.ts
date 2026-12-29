import { expectAssignable, expectError, expectType } from 'tsd';
import { createTelemetry } from '../src/telemetry/client.js';
import type { WrpcTelemetry, WrpcTelemetryOptions } from '../src/telemetry/client.js';
import type { RpcServerOptions, Router, ServerOptions, WrpcClientOptions } from '../index.js';
import type { PeerHostOptions } from '../src/webrtc/index.js';
import type { WorkersOptions } from '../src/worker/index.js';

declare const router: Router;
declare const api: NonNullable<WrpcTelemetryOptions['api']>;

const telemetry = createTelemetry({ api, includeIdentity: false });
expectType<WrpcTelemetry>(telemetry);
expectType<WrpcTelemetryOptions>(telemetry.options);
expectError(createTelemetry({ tracer: 'a tracer' }));

// One value for either end
expectAssignable<WrpcClientOptions>({ telemetry });
expectAssignable<WrpcClientOptions>({ telemetry: null });
expectAssignable<ServerOptions>({ router, telemetry });
expectAssignable<RpcServerOptions>({ router, telemetry });
expectAssignable<PeerHostOptions>({ router, telemetry });
expectAssignable<WorkersOptions>({ telemetry });

// The bare options are a server's alone
expectAssignable<ServerOptions>({ router, telemetry: { api } });
expectError<WrpcClientOptions>({ telemetry: { api } });
