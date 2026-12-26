'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { MessageChannel } = require('node:worker_threads');

const { Link, Moved, HIGH_WATER_MARK, VALUE_WEIGHT } = require('../../src/worker/link.js');
const { describeError, restoreError, unavailable } = require('../../src/worker/errors.js');
const { WrpcError, ConfigError } = require('../../src/errors.js');
const { createProxy } = require('../../src/rpc/sessions.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');

const linked = (t, options = {}) => {
  const { port1, port2 } = new MessageChannel();
  const near = new Link(port1, { isOwner: true, ...options });
  const far = new Link(port2, options);
  t.after(() => {
    near.close();
    far.close();
  });
  return { near, far };
};

// The channels the far end was opened, with what each was told.
const collect = (link) => {
  const opened = [];
  link.onOpen = (channel, payload) => {
    const seen = { channel, payload, messages: [], closed: undefined };
    channel.onMessage = (type, value) => seen.messages.push([type, value]);
    channel.onClose = (error) => (seen.closed = error);
    opened.push(seen);
  };
  return opened;
};

describe('Link', () => {
  it('should open a channel, carry values and texts in order, and close at both ends', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('call', { at: new Date(0) });
    channel.write(1, 'text');
    channel.send(2, new Map([['k', 1]]));
    channel.write(3, 'behind it');
    channel.close();
    await waitFor(() => opened[0]?.closed !== undefined, 'the far end to be closed');
    const [{ channel: other, payload, messages, closed }] = opened;
    assert.strictEqual(other.kind, 'call');
    assert.deepStrictEqual(payload, { at: new Date(0) });
    assert.deepStrictEqual(messages, [
      [1, 'text'],
      [2, new Map([['k', 1]])],
      [3, 'behind it'],
    ]);
    assert.strictEqual(closed, null);
    assert.strictEqual(channel.closed, true);
    assert.strictEqual(channel.write(1, 'late'), false);
  });

  it('should give the channels of the two ends ids that never meet', async (t) => {
    const { near, far } = linked(t);
    const atFar = collect(far);
    const atNear = collect(near);
    near.open('a', 1);
    far.open('b', 2);
    await waitFor(() => atFar.length === 1 && atNear.length === 1, 'both channels');
    assert.notStrictEqual(atFar[0].channel.id, atNear[0].channel.id);
  });

  it('should tell the other end why a channel was closed, the error whole', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('call', null);
    channel.close(new WrpcError('No', { code: 403, details: { why: 'x' }, expose: true, cause: new Error('deep') }));
    await waitFor(() => opened[0]?.closed, 'the close');
    const { closed } = opened[0];
    assert.ok(closed instanceof WrpcError);
    assert.strictEqual(closed.code, 403);
    assert.deepStrictEqual(closed.details, { why: 'x' });
    assert.strictEqual(closed.expose, true);
    assert.strictEqual(closed.cause.message, 'deep');
  });

  it('should send the bytes of a view alone, never the buffer behind it', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const slab = Buffer.alloc(65536, 'S');
    slab.write('somebody else', 100);
    near.open('socket', null).write(1, slab.subarray(0, 10));
    await waitFor(() => opened[0]?.messages.length === 1, 'the bytes');
    const [[, bytes]] = opened[0].messages;
    assert.strictEqual(bytes.byteLength, 10);
    assert.strictEqual(bytes.buffer.byteLength, 10);
    assert.strictEqual(slab.length, 65536, 'the sender keeps its own');
  });

  it('should throw a value that cannot be cloned at its sender, and keep the frames beside it', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('call', null);
    channel.write(1, 'before');
    assert.throws(() => channel.send(2, { fn() {} }), { name: 'DataCloneError' });
    assert.throws(() => near.open('call', { fn() {} }), { name: 'DataCloneError' });
    channel.write(3, 'after');
    await waitFor(() => opened[0]?.messages.length === 2, 'both texts');
    assert.deepStrictEqual(
      opened[0].messages.map(([type]) => type),
      [1, 3],
    );
    assert.strictEqual(opened.length, 1);
  });

  // The state of a session is a proxy, and structured clone refuses every one.
  it('should post the plain copy of a value with a proxy in it, and move what was to be moved', async (t) => {
    const { near, far } = linked(t);
    far.serve.echo = (value) => ({ given: value, state: createProxy({ n: 1 }, null) });
    const state = createProxy({ id: 'ada' }, null);
    assert.deepStrictEqual(await near.request('echo', [state]), { given: [{ id: 'ada' }], state: { n: 1 } });
    const opened = collect(far);
    const bytes = new Uint8Array(1000).fill(7);
    near.open('call', null).send(1, { state, bytes }, [bytes.buffer]);
    await waitFor(() => opened[0]?.messages.length === 1, 'the value');
    assert.deepStrictEqual(opened[0].messages[0][1], { state: { id: 'ada' }, bytes: new Uint8Array(1000).fill(7) });
    assert.strictEqual(bytes.byteLength, 0, 'moved, once');
    const kept = new Uint8Array(8);
    const refused = () => near.open('call', { state, bytes: kept, fn() {} }, [kept.buffer]);
    assert.throws(refused, { name: 'DataCloneError', message: /fn/ });
    assert.strictEqual(kept.byteLength, 8, 'nothing of a value that was refused is moved');
  });

  it('should post a batch frame by frame where one of its frames cannot be cloned, and say which it was', async (t) => {
    const log = recorder();
    const { near, far } = linked(t, { logger: log.writer });
    const opened = collect(far);
    const [one, other] = [near.open('call', null), near.open('call', null)];
    let closed = null;
    one.onClose = () => (closed = 'closed');
    one.write(1, 'before');
    one.write(2, { fn() {} });
    other.write(3, new Uint8Array([1, 2]));
    await waitFor(() => opened[1]?.messages.length === 1 && opened[0].closed !== undefined, 'both channels');
    assert.deepStrictEqual(opened[0].messages, [[1, 'before']]);
    assert.match(opened[0].closed.message, /cannot be cloned/);
    assert.strictEqual(closed, 'closed');
    assert.deepStrictEqual(Array.from(opened[1].messages[0][1]), [1, 2]);
    assert.strictEqual(log.find('link.frame').err.name, 'DataCloneError');
  });

  it('should answer false past the high-water mark and drain once the other end took it', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('feed', null);
    let drained = 0;
    channel.onDrain = () => drained++;
    let sent = 0;
    while (channel.send(1, sent)) sent++;
    assert.strictEqual(sent, HIGH_WATER_MARK / VALUE_WEIGHT);
    assert.ok(channel.bufferedAmount > HIGH_WATER_MARK);
    await waitFor(() => drained === 1, 'the drain');
    assert.strictEqual(opened[0].messages.length, sent + 1);
  });

  it('should hold the sender for as long as the other end is paused', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('feed', null);
    await waitFor(() => opened.length === 1, 'the channel');
    opened[0].channel.pause();
    let drained = false;
    channel.onDrain = () => (drained = true);
    while (channel.send(1, 'x'));
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.strictEqual(drained, false);
    opened[0].channel.resume();
    await waitFor(() => drained, 'the drain');
  });

  it('should answer requests, move what is to be moved, and carry a refusal', async (t) => {
    const { near, far } = linked(t);
    far.serve = {
      __proto__: null,
      double: (n) => n * 2,
      bytes: () => {
        const bytes = new Uint8Array(8);
        return new Moved(bytes, [bytes.buffer]);
      },
      refuse: async () => {
        throw new ConfigError('not like this');
      },
      odd: () => () => {},
    };
    assert.strictEqual(await near.request('double', 21), 42);
    assert.strictEqual((await near.request('bytes')).length, 8);
    await assert.rejects(near.request('refuse'), { name: 'ConfigError', code: 'ALX_ERR_CONFIG' });
    await assert.rejects(near.request('odd'), { name: 'DataCloneError' });
    await assert.rejects(near.request('toString'), { name: 'ProtocolError' });
    await assert.rejects(
      near.request('double', () => {}),
      { name: 'DataCloneError' },
    );
  });

  it('should give up on a request nobody answers in time', async (t) => {
    const { near, far } = linked(t);
    far.serve = { __proto__: null, hang: () => new Promise(() => {}) };
    await assert.rejects(near.request('hang', null, { timeout: 20 }), { name: 'ClosedError' });
  });

  it('should tell a thread that answers from one that does not', async (t) => {
    const { near, far } = linked(t);
    assert.strictEqual(await near.ping(1000), true);
    far.close();
    assert.strictEqual(await near.ping(20), false);
  });

  it('should fail everything that waits when the other end goes', async (t) => {
    const { near, far } = linked(t);
    collect(far);
    far.serve = { __proto__: null, hang: () => new Promise(() => {}) };
    const channel = near.open('call', null);
    let closed = null;
    channel.onClose = (error) => (closed = error);
    const asked = near.request('hang');
    let over = null;
    near.onClose = (error) => (over = error);
    far.close();
    await assert.rejects(asked, { name: 'ClosedError' });
    assert.strictEqual(closed.name, 'ClosedError');
    assert.strictEqual(over.name, 'ClosedError');
    assert.throws(() => near.open('call', null), { name: 'ClosedError' });
    await assert.rejects(near.request('hang'), { name: 'ClosedError' });
  });

  it('should deliver what was said before the goodbye', async (t) => {
    const { near, far } = linked(t);
    const opened = collect(far);
    const channel = near.open('call', null);
    for (let i = 0; i < 1500; i++) channel.write(1, `${i}`);
    near.close();
    await waitFor(() => opened[0]?.closed, 'the end');
    assert.strictEqual(opened[0].messages.length, 1500);
  });

  it('should refuse a channel nobody serves, and outlive a listener that throws', async (t) => {
    const lines = [];
    const { near, far } = linked(t, { logger: { error: (line) => lines.push(line) } });
    const refused = near.open('call', null);
    let why = null;
    refused.onClose = (error) => (why = error);
    await waitFor(() => why !== null, 'the refusal');
    assert.strictEqual(why.name, 'ProtocolError');
    const heard = [];
    far.onOpen = (channel) => {
      channel.onMessage = (type, value) => {
        heard.push(value);
        if (value === 'bad') throw new Error('listener');
      };
    };
    const channel = near.open('call', null);
    channel.write(1, 'bad');
    channel.write(1, 'good');
    await waitFor(() => heard.length === 2, 'both');
    assert.strictEqual(lines.length, 1);
  });
});

describe('the errors between threads', () => {
  it('should keep the name and the fields of an error of any class', () => {
    const error = Object.assign(new TypeError('bad'), { code: 409, statusCode: 409, expose: true, details: [1] });
    const back = restoreError(structuredClone(describeError(error)));
    assert.ok(back instanceof Error);
    assert.strictEqual(back.name, 'TypeError');
    assert.strictEqual(back.code, 409);
    assert.strictEqual(back.statusCode, 409);
    assert.strictEqual(back.expose, true);
    assert.deepStrictEqual(back.details, [1]);
    assert.strictEqual(back.stack, error.stack);
  });

  it('should keep the errors behind one, ten at most', () => {
    const errors = Array.from({ length: 12 }, (_, n) => new WrpcError(`replica ${n}`, { code: 503 }));
    const back = restoreError(
      structuredClone(describeError(new AggregateError(errors, 'all of them', { cause: 'x' }))),
    );
    assert.ok(back instanceof AggregateError);
    assert.strictEqual(back.message, 'all of them');
    assert.strictEqual(back.cause.message, 'x');
    assert.strictEqual(back.errors.length, 10);
    assert.ok(back.errors[9] instanceof WrpcError);
    assert.strictEqual(back.errors[9].message, 'replica 9');
    // One that holds itself is described as deep as a chain of causes.
    const loop = new AggregateError([], 'loop');
    loop.errors.push(loop);
    assert.strictEqual(restoreError(describeError(loop)).errors[0].errors[0].errors[0].errors, undefined);
  });

  it('should leave out details that cannot be cloned, bound a chain of causes, and take a throw of anything', () => {
    const error = new WrpcError('x', { code: 400, details: { fn() {} } });
    assert.strictEqual('details' in restoreError(describeError(error)), false);
    let chain = new Error('0');
    for (let i = 1; i < 10; i++) chain = new Error(`${i}`, { cause: chain });
    let depth = 0;
    for (let e = restoreError(describeError(chain)); e.cause; e = e.cause) depth++;
    assert.strictEqual(depth, 3);
    assert.strictEqual(restoreError(describeError('just text')).message, 'just text');
    assert.strictEqual(restoreError(describeError(Symbol('s'))).message, 'Symbol(s)');
    const odd = Object.assign(new Error('x'), { message: { __proto__: null }, name: Symbol('n'), stack: undefined });
    const { name, message } = restoreError(structuredClone(describeError(odd)));
    assert.deepStrictEqual([name, message], ['Symbol(n)', '']);
  });

  it('should say why there is no thread in a 503 the peer may read', () => {
    const error = unavailable('worker-lost');
    assert.strictEqual(error.code, 503);
    assert.deepStrictEqual(error.details, { reason: 'worker-lost' });
    assert.strictEqual(error.expose, true);
  });
});
