'use strict';

// What a page that imports the main entry is NOT made to carry. In 4.2 it was
// 50 KB with a WebTransport client, the hooks of a client, its OpenTelemetry
// writer and the proxy of a worker in it, whatever the page used; 5.0 made
// each a subpath's own. One `require` of any of these files in the client core
// brings it back for everybody, and the budget of scripts/size.js would only
// say that something did: this says what.

const path = require('node:path');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const esbuild = require('esbuild');

const ROOT = path.join(__dirname, '..', '..');

// The files of src/ a page's bundle of `entries` has.
const filesOf = async (...entries) => {
  const result = await esbuild.build({
    stdin: { contents: entries.map((entry) => `require('./src/${entry}');`).join('\n'), resolveDir: ROOT },
    bundle: true,
    platform: 'browser',
    conditions: ['browser'],
    write: false,
    metafile: true,
    logLevel: 'silent',
  });
  const files = Object.keys(result.metafile.inputs).filter((file) => file.startsWith('src/'));
  return new Set(files.map((file) => file.slice('src/'.length)));
};

const MAIN = 'index.browser.js';
// By the subpath that has it instead: its entry, and what comes with it alone.
const ELSEWHERE = {
  './wt': ['client/webtransport.js', 'webtransport/channel.js', 'webtransport/framing.js', 'webtransport/streams.js'],
  './hooks': ['client/hooks.js', 'client/attempts.js', 'lifecycle.js', 'event-order.js', 'raw.js'],
  './worker': [
    'worker/browser.js',
    'client/proxy.js',
    'client/holds.js',
    'client/pages.js',
    'client/event-transport.js',
  ],
  './telemetry': ['telemetry/client.js', 'telemetry/shared.js'],
  './protoarray': ['protoarray/index.js', 'protoarray/client-payloads.js'],
  './sse': ['sse/client.js'],
};
// Behind a transport's per-message compression: the wt and webrtc entries'.
const COMPRESSION = ['compression/index.js', 'compression/native.browser.js', 'sequencer.js'];

describe('the bundle of a page', () => {
  it('should hold nothing of a subpath the page does not import', async () => {
    const files = await filesOf(MAIN);
    assert.ok(files.has('client/core.js') && files.has('client/transports.js'), [...files].join(', '));
    for (const [subpath, own] of Object.entries(ELSEWHERE)) {
      for (const file of own) assert.ok(!files.has(file), `the main entry bundles ${file}, which is ${subpath}'s`);
    }
    for (const file of COMPRESSION) assert.ok(!files.has(file), `the main entry bundles ${file}`);
  });

  it('should hold what a subpath brings once the page imports it, over the one client core', async () => {
    for (const own of Object.values(ELSEWHERE)) {
      const [entry] = own;
      const files = await filesOf(MAIN, entry);
      for (const file of own) assert.ok(files.has(file), `${entry} does not bring ${file}`);
      assert.ok(files.has('client/core.js'));
    }
  });

  // The server's writer and pipeline are a peer's: no client carries them.
  it('should hold no server half, whichever subpaths of a client it imports', async () => {
    const files = await filesOf(MAIN, ...Object.values(ELSEWHERE).map(([entry]) => entry));
    const server = [...files].filter((file) => file.startsWith('rpc/') || file === 'telemetry/server.js');
    assert.deepEqual(server, []);
  });
});
