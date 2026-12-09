'use strict';

// A worker's port paces its writers. A MessagePort takes whatever it is
// posted and has no `bufferedAmount` to ask: a page behind a worker wrote a
// whole upload into the port — and a writer that never yields (writeAll()
// over one buffer) could not even be told to wait. The port asks its far end
// instead: a megabyte posted, a ping, and the pong is the 'drain'.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient } = require('../../src/client.js');
const { waitFor } = require('../helpers/wait.js');
const { KIB, MIB } = require('../helpers/streams.js');

const EventTransport = WrpcClient.transport.event;
const PACE_PING = { type: 'ping', pace: true };

// A page's transport and the far end of its port, held by the test: what
// the page posted is in `posted`, and `answer()` is the far end's word.
const dial = async (t, options = {}) => {
  let far = null;
  const worker = {
    postMessage(message, transfer) {
      far = transfer[0];
    },
  };
  const transport = new EventTransport('fake://worker');
  if (options.codec) transport.codec = options.codec;
  const state = { transport, posted: [], drains: 0, messages: [] };
  transport.on('drain', () => state.drains++);
  transport.on('message', (data) => state.messages.push(data));
  await transport.open({ worker });
  far.onmessage = ({ data }) => state.posted.push(data);
  far.start();
  state.answer = (message) => far.postMessage(message);
  t.after(() => {
    transport.close();
    far.close();
  });
  // The first ping names the revision: what a far end answers it with.
  await waitFor(() => state.posted.length === 1, 'the port never said its revision');
  state.posted.length = 0;
  return state;
};

const pings = (state) => state.posted.filter((data) => typeof data === 'string' && data.includes('"ping"'));

describe('ClientEventTransport: write() paces on the far end of the port', () => {
  it('should pace nothing before the far end answered at all', async (t) => {
    const state = await dial(t);
    for (let i = 0; i < 40; i++) assert.strictEqual(state.transport.write(new Uint8Array(64 * KIB)), true);
    await waitFor(() => state.posted.length === 40, 'the chunks never arrived');
    assert.deepStrictEqual(pings(state), []);
  });

  it('should answer false a megabyte past the last answer, ask once, and drain on the pong', async (t) => {
    const state = await dial(t);
    state.answer('{"type":"pong","v":2}');
    await waitFor(() => state.transport.revision === 2, 'the first pong never arrived');
    for (let i = 0; i < 16; i++) assert.strictEqual(state.transport.write(new Uint8Array(64 * KIB)), true);
    assert.strictEqual(state.transport.write(new Uint8Array(64 * KIB)), false, 'a megabyte and a chunk went unasked');
    assert.strictEqual(state.transport.write(new Uint8Array(64 * KIB)), false);
    await waitFor(() => state.posted.length === 19, 'the chunks never arrived');
    // Asked once, behind the chunk that crossed the mark; a refused write
    // is posted all the same.
    assert.deepStrictEqual(
      pings(state).map((text) => JSON.parse(text)),
      [PACE_PING],
    );
    assert.deepStrictEqual(JSON.parse(state.posted[17]), PACE_PING);
    assert.strictEqual(state.drains, 0);
    state.answer('{"type":"pong"}');
    await waitFor(() => state.drains === 1, 'the pong was not the drain');
    assert.deepStrictEqual(state.messages, [], 'the transport’s own pong was handed to the client');
    // And a megabyte more from here.
    for (let i = 0; i < 16; i++) assert.strictEqual(state.transport.write(new Uint8Array(64 * KIB)), true);
    assert.strictEqual(state.transport.write(new Uint8Array(1)), false);
  });

  it('should count what it posts in text as well, and leave a pong it did not ask for to the client', async (t) => {
    const state = await dial(t);
    state.answer('{"type":"pong","v":2}');
    await waitFor(() => state.transport.revision === 2, 'the first pong never arrived');
    state.answer('{"type":"pong"}');
    await waitFor(() => state.messages.length === 1, 'a pong nobody asked for was swallowed');
    assert.strictEqual(state.transport.write('x'.repeat(MIB)), true);
    assert.strictEqual(state.transport.write('x'), false);
  });

  it('should learn from the first pong whether the far end carries a stream’s limit', async (t) => {
    const older = await dial(t);
    assert.strictEqual(older.transport.pacing, false, 'said before the far end answered');
    older.answer('{"type":"pong","v":2}');
    await waitFor(() => older.transport.revision === 2, 'the first pong never arrived');
    assert.strictEqual(older.transport.pacing, false, 'a worker that said nothing of limits');
    const newer = await dial(t);
    newer.answer('{"type":"pong","v":2,"pace":true}');
    await waitFor(() => newer.transport.pacing, 'the far end’s `pace` was not heard');
  });

  it('should ask in the codec of the connection', async (t) => {
    const codec = {
      encode: (packet) => `c:${JSON.stringify(packet)}`,
      decode: (data) => JSON.parse(data.slice(2)),
    };
    const state = await dial(t, { codec });
    state.answer('c:{"type":"pong","v":1,"pace":true}');
    await waitFor(() => state.transport.pacing, 'the first pong never arrived');
    assert.strictEqual(state.transport.write(new Uint8Array(MIB)), true);
    assert.strictEqual(state.transport.write(new Uint8Array(1)), false);
    await waitFor(() => state.posted.length === 3, 'the ping never arrived');
    assert.strictEqual(state.posted[2], `c:${JSON.stringify(PACE_PING)}`);
    state.answer('c:{"type":"pong"}');
    await waitFor(() => state.drains === 1, 'a pong in the codec was not the drain');
  });

  it('should start over on a port that is opened again', async (t) => {
    const state = await dial(t);
    state.answer('{"type":"pong","v":2}');
    await waitFor(() => state.transport.revision === 2, 'the first pong never arrived');
    state.transport.write(new Uint8Array(MIB));
    assert.strictEqual(state.transport.write(new Uint8Array(1)), false);
    state.transport.close();
    const again = await dial(t);
    assert.strictEqual(again.transport.write(new Uint8Array(2 * MIB)), true, 'a new port inherited an old refusal');
  });
});
