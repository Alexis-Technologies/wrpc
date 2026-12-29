'use strict';

// The browser types condition has one job: a browser TS project WITHOUT
// @types/node must compile against src/index.browser.d.ts and
// src/sse/client.d.ts, and a server name imported there must be a compile
// error instead of an `undefined` at runtime. tsd cannot check the first
// half (its run always has node types available), so this test drives the
// repo's own tsc with
// `types: []` over a fixture that uses the browser surface — and expects
// exactly the server-name errors the fixture marks.

const path = require('node:path');
const { existsSync } = require('node:fs');
const { mkdtemp, writeFile } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const { execFile } = require('node:child_process');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const ROOT = path.join(__dirname, '..', '..');
const TSC = path.join(ROOT, 'node_modules', '.bin', 'tsc');

const run = (command, args, options) =>
  new Promise((resolve) => {
    execFile(command, args, options, (error, stdout, stderr) => {
      resolve({ code: error?.code ?? 0, stdout: String(stdout), stderr: String(stderr) });
    });
  });

const FIXTURE = `
import {
  WrpcClient,
  WrpcError,
  WrpcReadable,
  WrpcWritable,
  Emitter,
  EventStream,
  connect,
  createEventStream,
  chunkEncode,
  chunkDecode,
} from '${ROOT}/src/index.browser.js';
import { WrpcClientProxy, ClientEventTransport } from '${ROOT}/src/worker/browser.js';
import { ClientWtTransport } from '${ROOT}/src/client/webtransport.js';
import { ClientSseTransport, SseParser, CHANNEL_HEADER } from '${ROOT}/src/sse/client.js';
import { WrpcPeer, wrpcSignaler, createW3cAdapter, defineRouter, procedure } from '${ROOT}/src/webrtc/browser.js';
import { createSealer, createOpener, createIdentity, aead } from '${ROOT}/src/encryption/browser.js';

interface Api {
  chat: { send: (args: { text: string }) => Promise<{ ok: boolean }> };
}

async function main() {
  const client = await connect<Api>('wss://example.test/api', {
    generateId: () => 'id-1',
    protocols: ['wrpc.v1'],
  });
  const answer = await client.api.chat.send({ text: 'hi' });
  answer.ok satisfies boolean;
  void WrpcClient;
  void WrpcClientProxy;
  void ClientEventTransport;
  void ClientWtTransport;
  void createSealer;
  void createOpener;
  void createIdentity;
  void aead;
  void WrpcError;
  void WrpcReadable;
  void WrpcWritable;
  void Emitter;
  void EventStream;
  void createEventStream;
  void chunkEncode;
  void chunkDecode;
  void ClientSseTransport;
  void SseParser;
  void CHANNEL_HEADER;
  // A browser peer: its router, its signaler over the client, the native adapter.
  const router = defineRouter({ chat: { hello: procedure({ handler: async (context) => context.client.id }) } });
  const peer = new WrpcPeer({ router, signaler: wrpcSignaler(client), rtc: createW3cAdapter() });
  const mesh = peer.join('lobby');
  mesh.broadcast('chat/note', 1) satisfies number;
}
void main;

// The server surface must NOT exist here: each of these is the compile
// error that replaces an \`undefined\` at runtime in a browser bundle.
// @ts-expect-error Server is not part of the browser types
import { Server } from '${ROOT}/src/index.browser.js';
// @ts-expect-error the channel registry is server machinery
import { SseChannels } from '${ROOT}/src/sse/client.js';
// @ts-expect-error the signaling unit is server machinery
import { createSignalingUnit } from '${ROOT}/src/webrtc/browser.js';
void Server;
void SseChannels;
void createSignalingUnit;
`;

const TSCONFIG = {
  compilerOptions: {
    strict: true,
    noEmit: true,
    target: 'es2022',
    module: 'node18',
    moduleResolution: 'node16',
    // The whole point: NO ambient node types. Only the DOM and the
    // language itself may satisfy the browser type graph.
    types: [],
    lib: ['es2022', 'dom', 'dom.iterable'],
    skipLibCheck: false,
  },
  include: ['./browser-types.fixture.ts'],
};

describe('browser types', () => {
  it('should compile the browser d.ts without @types/node and hide the server surface', async (t) => {
    if (!existsSync(TSC)) return void t.skip('typescript is not installed');
    const dir = await mkdtemp(path.join(tmpdir(), 'wrpc-browser-types-'));
    await writeFile(path.join(dir, 'browser-types.fixture.ts'), FIXTURE);
    await writeFile(path.join(dir, 'tsconfig.json'), JSON.stringify(TSCONFIG, null, 2));
    const checked = await run(TSC, ['-p', path.join(dir, 'tsconfig.json')], { cwd: dir });
    assert.strictEqual(checked.code, 0, `tsc rejected the browser type surface:\n${checked.stdout}${checked.stderr}`);
  });
});
