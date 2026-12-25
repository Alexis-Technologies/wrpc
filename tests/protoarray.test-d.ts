import { expectType, expectAssignable, expectError } from 'tsd';
import { protoarrayCodec, ProtoarrayCodec, ProtoarrayCodecOptions } from '../src/protoarray/index.js';
import {
  WrpcClient,
  Server,
  isNegotiatedCodec,
  WrpcNegotiatedCodec,
  WrpcConnectionCodec,
  defineRouter,
} from '../index.js';

const codec = protoarrayCodec();
expectType<ProtoarrayCodec>(codec);
expectAssignable<WrpcNegotiatedCodec>(codec);
expectType<ReadonlyArray<'text' | 'binary'>>(codec.forms);
expectType<string[]>(codec.offers('sse'));
expectType<string | null>(codec.select(['pa.t.x']));
expectType<WrpcConnectionCodec>(codec.open('pa.t.x'));
expectType<string | Uint8Array>(codec.open('pa.t.x').encode({ type: 'ping' }));
expectAssignable<ProtoarrayCodecOptions>({ forms: ['binary', 'text'] });
expectError(protoarrayCodec({ forms: ['json'] }));

declare const value: unknown;
if (isNegotiatedCodec(value)) expectType<WrpcNegotiatedCodec>(value);

new Server({ router: defineRouter({}), codec });
WrpcClient.connect('ws://x', { codec });
