'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { readRaw, readMessage } = require('../src/raw.js');
const { RAW_IN } = require('../src/wire.js');
const { protoarrayCodec } = require('../src/protoarray/index.js');

const FIELD = { call: 'args', subscribe: 'args', event: 'data', data: 'data', callback: 'result', end: undefined };

// A seeded generator: a failure names the seed that made it.
const random = (seed) => {
  let state = (seed * 2654435761) >>> 1;
  return (below) => {
    state = (state * 1103515245 + 12345) & 0x7fffffff;
    return Math.floor((state / 0x7fffffff) * below) % below;
  };
};

const STRINGS = ['', 'a', '\\', '"', '\\"', '}{', '],[', 'é\u2028', 'args', '\\\\', '\t', '😀'];
const valueOf = (int, depth = 0) => {
  const kind = int(depth > 3 ? 5 : 8);
  if (kind === 0) return null;
  if (kind === 1) return int(1e6) / 7;
  if (kind === 2) return STRINGS[int(STRINGS.length)];
  if (kind === 3) return int(2) === 0;
  if (kind === 4) return -int(99);
  if (kind < 7) return Array.from({ length: int(4) }, () => valueOf(int, depth + 1));
  const object = {};
  for (let i = int(4); i > 0; i--) object[STRINGS[int(STRINGS.length)] + i] = valueOf(int, depth + 1);
  return object;
};
const packetOf = (int) => {
  const type = Object.keys(FIELD)[int(6)];
  const packet = { type };
  for (const key of ['id', 'method', 'name', 'meta', 'args', 'data', 'result', 'error', 'timeout']) {
    if (int(2) === 0) packet[key] = valueOf(int);
  }
  return packet;
};
const SPACES = ['', ' ', '\n', '\t '];
const textOf = (int, value) => SPACES[int(4)] + JSON.stringify(value, null, [0, 1, '\t'][int(3)]) + SPACES[int(4)];

// The packet a raw reading describes, its payload parsed.
const settled = (packet) => {
  const raw = packet[RAW_IN];
  const copy = { ...packet };
  delete copy[RAW_IN];
  if (raw !== null) copy[FIELD[packet.type]] = JSON.parse(raw);
  return { copy, raw };
};
const same = (read, whole, text) => {
  const packets = [read].flat();
  const wanted = [whole].flat();
  assert.equal(packets.length, wanted.length);
  packets.forEach((packet, i) => assert.deepEqual(settled(packet).copy, wanted[i], text));
};

describe('the raw layer', () => {
  it('should read what JSON.parse reads, the payload aside, whatever is in it', () => {
    for (let seed = 1; seed <= 4000; seed++) {
      const int = random(seed);
      const source = int(3) === 0 ? Array.from({ length: 1 + int(3) }, () => packetOf(int)) : packetOf(int);
      const text = textOf(int, source);
      const read = readRaw(text);
      assert.notEqual(read, undefined, `seed ${seed}: ${text}`);
      same(read, JSON.parse(text), `seed ${seed}`);
    }
  });

  it('should never take a message for a packet that JSON.parse refuses, its payload aside', () => {
    let refused = 0;
    for (let seed = 1; seed <= 9000; seed++) {
      const int = random(seed);
      const text = textOf(int, packetOf(int));
      const at = int(text.length);
      const noise = '"\\{}[],:x0 '[int(11)];
      const broken = [
        text.slice(0, at),
        text.slice(0, at) + noise + text.slice(at),
        text.slice(0, at) + text.slice(at + 1),
      ];
      const mutated = broken[int(3)];
      let whole = undefined;
      try {
        whole = JSON.parse(mutated);
      } catch {
        // Not JSON as a whole: its payload has to be what is broken.
      }
      const read = readRaw(mutated);
      if (read === undefined) continue;
      if (whole !== undefined) same(read, whole, `seed ${seed}`);
      else {
        assert.throws(() => JSON.parse(read[RAW_IN]), `seed ${seed}: ${mutated}`);
        refused++;
      }
    }
    assert.ok(refused > 50, `the noise fell into ${refused} payloads`);
  });

  it('should leave to JSON.parse a payload key that comes twice, or is written with an escape', () => {
    for (const text of [
      '{"type":"call","id":"1","args":1,"args":2}',
      '{"type":"call","id":"1","\\u0061rgs":2}',
      '{"type":"call","id":"1","args":1,}',
      '{"type":"call"} x',
      '[{"type":"call"},]',
      '[1]',
      '"text"',
      '',
    ]) {
      assert.equal(readRaw(text), undefined, text);
    }
    assert.deepEqual(readMessage('{"type":"call","id":"1","args":1,"args":2}', true).args, 2);
    assert.equal(readMessage('null'), null);
    assert.equal(readMessage('{"a":'), null);
  });

  it('should keep the text of a payload exactly, and the envelope of one that is broken', () => {
    const packet = readMessage('{"type":"call","id":"7","method":"u/m","args": {"a": 1.0, "a":2e0} }', true);
    assert.equal(packet[RAW_IN], '{"a": 1.0, "a":2e0}');
    const broken = readMessage('{"type":"call","id":"7","method":"u/m","args":{"a":}}');
    assert.deepEqual([broken.id, broken.method, broken[RAW_IN]], ['7', 'u/m', '{"a":}']);
  });

  it('should read deep nesting and long escapes in one pass, without the stack', () => {
    const deep = `{"type":"call","id":"1","args":${'['.repeat(200_000)}${']'.repeat(200_000)}}`;
    assert.equal(readRaw(deep)[RAW_IN].length, 400_000);
    const quotes = `{"type":"call","id":"1","args":"${'\\"'.repeat(200_000)}"}`;
    assert.equal(readRaw(quotes)[RAW_IN].length, 400_002);
  });

  for (const form of ['text', 'binary']) {
    it(`should leave the payload of a codec's packet raw in its ${form} form`, () => {
      const codec = protoarrayCodec({ forms: [form] });
      const connection = codec.open(codec.offers('ws')[0]);
      const args = { a: 1, s: '],"' };
      const packets = [
        { type: 'call', id: '1', method: 'u/m', args, meta: { x: 1 } },
        { type: 'call', id: '2', method: 'u/m' },
        { type: 'subscribe', id: 's', method: 'u/f', args, lastEventId: '9' },
        { type: 'event', name: 'u/e', data: [1] },
        { type: 'ping' },
      ];
      for (const packet of packets) {
        const wire = connection.encode(packet);
        const read = connection.decode(wire, true);
        const { copy, raw } = settled(read);
        assert.deepEqual(copy, connection.decode(wire));
        assert.equal(raw, packet.args || packet.data ? JSON.stringify(packet.args ?? packet.data) : null);
      }
      const batch = connection.decode(connection.encode(packets.slice(0, 2)), true);
      assert.deepEqual(
        batch.map((packet) => packet[RAW_IN]),
        [JSON.stringify(args), null],
      );
      // JSON written before the codec was agreed on is read raw as well.
      const plain = connection.decode(JSON.stringify(packets[0]), true);
      assert.equal(plain[RAW_IN], JSON.stringify(args));
      if (form === 'binary') return;
      const broken = connection.decode('[0,"1","u/m",{"a":}]', true);
      assert.deepEqual([broken.id, broken[RAW_IN]], ['1', '{"a":}']);
      const texts = ['[0,"1"', '[0,"1",]', '{"a":', 'x'];
      for (const text of texts) assert.throws(() => connection.decode(text, true), TypeError);
    });
  }
});
