'use strict';

// A room's event across the backplane in the protoarray codec's envelope
// (protocol.md#backplane): `wrpc-pa:<id>:` and the positional array, its
// data written by the `emits` schema where the entry has one — turned on by
// `codec.backplane`, the second step of a rollout whose first put the codec
// on every instance.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const protoarray = require('@alexify/protoarray');
const { Schema } = require('@alexify/metaschema');
const { defineRouter, procedure } = require('../../index.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const Tick = new Schema('Tick', { n: 'number', label: 'string' });

const router = (backplane) =>
  defineRouter(
    {
      room: {
        join: procedure({ access: 'public', handler: async (context) => void context.client.join('r') }),
        tick: procedure({
          access: 'public',
          handler: async (context, data) => context.server.to('r').emit('room/tick', data),
        }),
        note: procedure({
          access: 'public',
          handler: async (context, data) => context.server.to('r').emit('room/note', data),
        }),
        emits: { tick: { data: Tick }, note: { data: { text: 'string' } } },
      },
    },
    { codec: { backplane } },
  );

// What crossed the backplane, as it crossed.
const tapped = () => {
  const backplane = new MemoryBackplane();
  const published = [];
  const publish = backplane.publish.bind(backplane);
  backplane.publish = (channel, message) => {
    published.push(message);
    return publish(channel, message);
  };
  return { backplane, published };
};

const pair = async (
  t,
  { backplane, codecs = [protoarrayCodec({ protoarray }), protoarrayCodec({ protoarray })], on = true },
) => {
  const a = await bootServer(t, { router: router(on), backplane, codec: codecs[0] });
  const b = await bootServer(t, { router: router(on), backplane, codec: codecs[1] });
  const listener = await connectClient(t, b.url);
  await listener.load('room');
  await listener.api.room.join();
  const speaker = await connectClient(t, a.url);
  await speaker.load('room');
  return { listener, speaker };
};

describe('the backplane under the protoarray codec', () => {
  it("should carry a room's event in the codec's envelope, its data by its schema", async (t) => {
    const { backplane, published } = tapped();
    const { listener, speaker } = await pair(t, { backplane });
    const heard = [];
    listener.api.room.on('tick', (data) => heard.push(data));
    listener.api.room.on('note', (data) => heard.push(data));
    await speaker.api.room.tick({ n: 1, label: 'one' });
    await speaker.api.room.note({ text: 'plain' });
    await waitFor(() => heard.length === 2, 'both events crossed');
    assert.deepEqual(heard, [{ n: 1, label: 'one' }, { text: 'plain' }]);
    const id = require('../../src/protoarray/snapshots.js').broadcast.at(-1).id;
    const ticks = published.filter((message) => message.includes('room/tick'));
    assert.ok(ticks[0].startsWith(`wrpc-pa:${id}:[`), ticks[0]);
    assert.ok(ticks[0].includes('[1,"one"]'), 'the data as its schema wrote it');
    const notes = published.filter((message) => message.includes('room/note'));
    assert.ok(notes[0].includes('{"text":"plain"}'), 'no schema protoarray reads: the data as JSON');
    assert.equal(protoarray.Schema.from(Tick).encode({ n: 1, label: 'one' }).length, 2);
  });

  it('should keep the envelope JSON where codec.backplane is off', async (t) => {
    const { backplane, published } = tapped();
    const { listener, speaker } = await pair(t, { backplane, on: false });
    const heard = [];
    listener.api.room.on('tick', (data) => heard.push(data));
    await speaker.api.room.tick({ n: 2, label: 'two' });
    await waitFor(() => heard.length === 1, 'the event crossed');
    assert.ok(published.every((message) => message.startsWith('{')));
  });

  it('should drop, and say, what an instance without the codec cannot read', async (t) => {
    const { backplane } = tapped();
    const lines = [];
    const logger = { warn: (entry) => lines.push(entry), info() {}, debug() {}, error() {}, child: () => logger };
    const a = await bootServer(t, { router: router(true), backplane, codec: protoarrayCodec({ protoarray }) });
    const b = await bootServer(t, { router: router(true), backplane, logger });
    const listener = await connectClient(t, b.url);
    await listener.load('room');
    await listener.api.room.join();
    const speaker = await connectClient(t, a.url);
    await speaker.load('room');
    await speaker.api.room.tick({ n: 3, label: 'three' });
    await waitFor(() => lines.some((line) => line?.event === 'backplane.encoded'), 'the drop was said');
  });
});
