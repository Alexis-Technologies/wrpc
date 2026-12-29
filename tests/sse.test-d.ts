import { expectAssignable, expectError, expectType } from 'tsd';
import * as sse from '../src/sse/index.js';
import type { ClientSseTransport, SseChannels, SseEvent, SseOptions, SseParser, SseWriter } from '../src/sse/index.js';
import type { HttpCall, RpcServerOptions, Router, WrpcClientOptions } from '../index.js';

expectType<typeof SseParser>(sse.SseParser);
expectType<typeof ClientSseTransport>(sse.ClientSseTransport);
expectType<typeof SseChannels>(sse.SseChannels);
expectType<string>(sse.CHANNEL_HEADER);
expectType<Record<string, string>>(sse.SSE_HEADERS);

// The parser is incremental: a chunk yields the events it completed
const parser = new sse.SseParser();
// One event is capped while it is put together (16 MiB by default)
expectType<SseParser>(new sse.SseParser({ maxMessage: 1024 * 1024 }));
expectError(new sse.SseParser({ maxMessage: '1MiB' }));
expectType<Array<SseEvent>>(parser.push('data: hi\n\n'));
const [event] = parser.push('');
expectType<string | null>(event.id);
expectType<string>(event.event);
expectType<string>(event.data);

// The client transport is a class, handed to connect().
// No channelId property: the id is server-minted and learned from the
// `ready` frame, never generated (or exposed) client-side.
const transport = new sse.ClientSseTransport('https://host/api');
expectType<string>(transport.eventsUrl);
expectType<boolean>(transport.active);
expectType<'sse'>(sse.ClientSseTransport.kind);
expectAssignable<WrpcClientOptions>({ transport: sse.ClientSseTransport });
expectError<WrpcClientOptions>({ transport: 'sse' });
expectError(new sse.ClientSseTransport());

// SSE is configured through the core's `sse` option, or turned off
declare const router: Router;
expectAssignable<RpcServerOptions>({ router, sse: { retention: 60_000, replay: 200, heartbeat: 0 } });
expectAssignable<RpcServerOptions>({ router, sse: false });
expectError<RpcServerOptions>({ router, sse: { retention: 'soon' } });
expectAssignable<SseOptions>({ retry: 1000 });
// sse.compression: off by default, per-GET filter, the codings in the server's order
expectAssignable<SseOptions>({ compression: true });
expectAssignable<SseOptions>({
  compression: {
    encodings: [{ encoding: 'gzip', level: 9, memLevel: 8 }, 'br'],
    filter: (call) => call.headers?.['x-a'] === '1',
  },
});
expectError<SseOptions>({ compression: { level: 9 } });
expectAssignable<RpcServerOptions>({ router, sse: { compression: { filter: () => true } } });
expectError<SseOptions>({ compression: 'gzip' });

// A call that can stream is what the events endpoint needs
expectAssignable<HttpCall>({
  method: 'GET',
  url: '/api/events',
  headers: {},
  respond: () => {},
  stream: () => null,
});
declare const writer: SseWriter;
expectType<boolean>(writer.write('data: x\n\n'));
expectType<void>(writer.end());
