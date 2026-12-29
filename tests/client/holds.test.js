'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Holds } = require('../../src/client/holds.js');
const { MAX_STREAM_BUFFER, STREAM_IDLE_TIMEOUT } = require('../../src/streams.js');

const announcement = (id, cancel = true) => ({ type: 'stream', id, name: 'file', size: 10, cancel });
const callback = (id, result) => ({ type: 'callback', id, result });

const setup = () => {
  const dropped = [];
  const holds = new Holds((id, { code, isTold }) => dropped.push([id, code, isTold]));
  const open = (id, { cancel, owner } = {}) => {
    const packet = announcement(id, cancel);
    holds.open(id, JSON.stringify(packet), packet, owner);
  };
  return { holds, open, dropped };
};

const kinds = (messages) => messages.map(({ packet }) => (packet === null ? 'chunk' : (packet.status ?? 'announced')));

describe('Holds', () => {
  it('should hand a stream over whole and in order, once', (t) => {
    const { holds, open, dropped } = setup();
    t.after(() => holds.clear());
    open('s1');
    open('s2');
    holds.push('s1', new Uint8Array(3), null);
    holds.push('s1', new Uint8Array(4), null);
    holds.push('s1', '', { type: 'stream', id: 's1', status: 'end' });
    holds.push('s1', new Uint8Array(5), null);
    assert.deepStrictEqual(kinds(holds.take('s1')), ['announced', 'chunk', 'chunk', 'end']);
    assert.strictEqual(holds.has('s1'), false);
    assert.strictEqual(holds.size, 1);
    assert.deepStrictEqual(dropped, []);
  });

  it('should find the streams a packet names: in its text, or in its strings', (t) => {
    const { holds, open } = setup();
    t.after(() => holds.clear());
    open('s-1');
    open('quote"d');
    const named = (packet) => holds.named(JSON.stringify(packet), packet);
    assert.strictEqual(named(callback('c', { id: 's-2' })), null);
    assert.deepStrictEqual(named(callback('c', { list: [{ url: '/files/s-1?x' }] })), ['s-1']);
    assert.deepStrictEqual(named(callback('c', ['quote"d', 's-1'])), ['s-1', 'quote"d']);
    const bytes = callback('c', { id: 's-1', data: new Uint8Array(1e6), none: null, count: 1 });
    assert.deepStrictEqual(holds.named(new Uint8Array(3), bytes), ['s-1']);
    assert.deepStrictEqual(holds.named(null, callback('c', 'quote"d')), ['quote"d']);
    assert.strictEqual(holds.named(null, callback('c', undefined)), null);
  });

  it('should find an owner’s streams in the owner’s packets alone, and forget them with it', (t) => {
    const { holds, open, dropped } = setup();
    t.after(() => holds.clear());
    const a = {};
    const b = {};
    open('s1', { owner: a });
    open('s2', { owner: b });
    const packet = callback('c', ['s1', 's2']);
    assert.strictEqual(holds.named(null, packet), null);
    assert.deepStrictEqual(holds.named(null, packet, a), ['s1']);
    holds.drop(a);
    assert.strictEqual(holds.named(null, packet, a), null);
    assert.strictEqual(holds.has('s2'), true);
    assert.deepStrictEqual(dropped, []);
  });

  it('should give up the stream that goes past the bytes all of them may hold, and leave a reader one that failed', (t) => {
    const { holds, open, dropped } = setup();
    t.after(() => holds.clear());
    open('s1');
    open('s2');
    const half = new Uint8Array(MAX_STREAM_BUFFER / 2 - 256);
    holds.push('s1', half, null);
    holds.push('s2', half, null);
    holds.push('s2', new Uint8Array(1), null);
    assert.deepStrictEqual(dropped, [['s2', 413, true]]);
    holds.push('s2', half, null);
    assert.deepStrictEqual(kinds(holds.take('s2')), ['announced', 'terminate']);
    // Its bytes are free again.
    open('s3', { cancel: false });
    holds.push('s3', half, null);
    holds.push('s3', half, null);
    assert.deepStrictEqual(dropped.at(-1), ['s3', 413, false]);
    assert.deepStrictEqual(kinds(holds.take('s1')), ['announced', 'chunk']);
  });

  it('should keep nothing of a stream its sender took back but that', (t) => {
    const { holds, open, dropped } = setup();
    t.after(() => holds.clear());
    open('s1');
    holds.push('s1', new Uint8Array(1000), null);
    holds.push('s1', '', { type: 'stream', id: 's1', status: 'terminate' });
    assert.deepStrictEqual(kinds(holds.take('s1')), ['announced', 'terminate']);
    assert.deepStrictEqual(dropped, []);
  });

  it('should give up what got no byte for a whole tick, and forget it with the next', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const { holds, open, dropped } = setup();
    open('quiet');
    open('busy');
    open('whole');
    holds.push('whole', '', { type: 'stream', id: 'whole', status: 'end' });
    t.mock.timers.tick(STREAM_IDLE_TIMEOUT);
    assert.deepStrictEqual(dropped, []);
    holds.push('busy', new Uint8Array(1), null);
    t.mock.timers.tick(STREAM_IDLE_TIMEOUT);
    assert.deepStrictEqual(dropped, [
      ['quiet', 408, true],
      ['whole', 408, false],
    ]);
    assert.strictEqual(holds.size, 3);
    t.mock.timers.tick(STREAM_IDLE_TIMEOUT);
    assert.deepStrictEqual([holds.has('quiet'), holds.has('busy'), holds.has('whole')], [false, true, false]);
    for (let i = 0; i < 3; i++) t.mock.timers.tick(STREAM_IDLE_TIMEOUT);
    assert.strictEqual(holds.size, 0);
    // Armed again by the next one.
    open('later');
    for (let i = 0; i < 2; i++) t.mock.timers.tick(STREAM_IDLE_TIMEOUT);
    assert.deepStrictEqual(dropped.at(-1), ['later', 408, true]);
    holds.clear();
  });

  it('should hold within the bounds of whoever it holds for', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const { holds, open, dropped } = setup();
    holds.bound({ maxStreamBuffer: 2000, streamIdleTimeout: 50 });
    open('big');
    holds.push('big', new Uint8Array(1000), null);
    assert.deepStrictEqual(dropped, []);
    holds.push('big', new Uint8Array(1000), null);
    assert.deepStrictEqual(dropped, [['big', 413, true]]);
    open('quiet');
    for (let i = 0; i < 2; i++) t.mock.timers.tick(50);
    assert.deepStrictEqual(dropped.at(-1), ['quiet', 408, true]);
    holds.clear();
    // A wait that has no end arms no clock, as a client arms none.
    holds.bound({ streamIdleTimeout: Infinity });
    open('kept');
    t.mock.timers.tick(10 * STREAM_IDLE_TIMEOUT);
    assert.strictEqual(dropped.length, 2);
    assert.strictEqual(holds.has('kept'), true);
    // And what it was not told is the default of a stream's two ends.
    holds.push('kept', new Uint8Array(MAX_STREAM_BUFFER - 256 - 1), null);
    assert.strictEqual(dropped.length, 2);
    holds.push('kept', new Uint8Array(1), null);
    assert.deepStrictEqual(dropped.at(-1), ['kept', 413, true]);
    holds.clear();
  });

  it('should tell the senders of what it holds when it is closed, and nobody when it is cleared', () => {
    const { holds, open, dropped } = setup();
    open('s1');
    open('s2', { cancel: false });
    holds.close();
    assert.deepStrictEqual(dropped, [
      ['s1', 499, true],
      ['s2', 499, false],
    ]);
    open('s3');
    holds.clear();
    assert.strictEqual(dropped.length, 2);
    assert.strictEqual(holds.size, 0);
  });
});
