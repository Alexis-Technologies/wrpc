'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const protoarray = require('@alexify/protoarray');
const binaryWire = require('@alexify/protoarray/binary');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const history = require('../../src/protoarray/snapshots.js');
const { isNegotiatedCodec, isCodec } = require('../../index.js');
const { ConfigError } = require('../../src/errors.js');

const TEXT = `pa.t.${history.text.at(-1).id}`;
const BINARY = `pa.b.${history.binary.at(-1).id}`;

// What every packet kind of wRPC 4.0 carries, each field set
// (docs/reference/protocol.md#packets).
const CORPUS = [
  {
    type: 'call',
    id: 'b1f0',
    method: 'orders/create',
    args: { sku: 'x', n: 2 },
    meta: { idem: '9f3c' },
    timeout: 1500,
    tp: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    ts: 'a=1',
    auth: 'eyJhbGciOi',
  },
  { type: 'call', id: 7, method: 'math/double', args: [1, 2, 3] },
  { type: 'callback', id: 'b1f0', result: { ok: true } },
  { type: 'callback', id: 'b1f0', result: 'a string past twenty-one characters, as JSON' },
  { type: 'callback', id: 'b1f0', error: { message: 'Not found', code: 404, details: { issues: [] } } },
  { type: 'event', name: 'chat/message', data: { text: 'hi' } },
  { type: 'event', name: 'chat/confirm', data: { q: 1 }, id: 'ask-1', meta: { a: 1 }, tp: 't', ts: 's', auth: 'x' },
  {
    type: 'subscribe',
    id: 's1',
    method: 'chat/onMessage',
    args: {},
    lastEventId: '41',
    meta: { m: true },
    tp: 't',
    ts: 's',
    auth: 'y',
  },
  { type: 'data', id: 's1', data: { text: 'hi' }, eventId: '42' },
  { type: 'data', id: 's1', data: 0 },
  { type: 'end', id: 's1' },
  { type: 'end', id: 's1', error: { message: 'Forbidden', code: 403 } },
  { type: 'unsubscribe', id: 's1' },
  { type: 'cancel', id: 'b1f0' },
  { type: 'stream', id: '9a2c', name: 'video.mp4', size: 104857600, cancel: true, pace: true },
  { type: 'stream', id: '9a2c', status: 'end' },
  { type: 'stream', id: '9a2c', status: 'limit', limit: 2097152 },
  { type: 'ping' },
  { type: 'ping', enc: ['deflate-raw', 'gzip'] },
  { type: 'ping', pace: true },
  { type: 'pong', enc: 'deflate-raw' },
  { type: 'pong', v: 2, pace: true },
];

const PAYLOADS = { call: 'args', subscribe: 'args', callback: 'result', event: 'data', data: 'data' };

// A packet as it comes back: a payload left out is null on this codec.
const expected = (packet) => {
  const field = PAYLOADS[packet.type];
  return field === undefined || field in packet ? packet : { ...packet, [field]: null };
};

// The decoded packet with its undefined fields gone, as JSON would leave it.
const plain = (packet) => {
  const out = {};
  for (const key of Object.keys(packet)) if (packet[key] !== undefined) out[key] = packet[key];
  return out;
};

const BACKENDS = [
  ['the built-in envelope', () => protoarrayCodec()],
  ['an injected protoarray', () => protoarrayCodec({ protoarray, binary: binaryWire })],
];

describe('protoarrayCodec', () => {
  describe('the negotiation', () => {
    it('should be a negotiated codec, never a static one', () => {
      const codec = protoarrayCodec();
      assert.equal(isNegotiatedCodec(codec), true);
      assert.equal(isCodec(codec), false);
      assert.equal(isNegotiatedCodec({ encode() {}, decode() {} }), false);
      assert.equal(isNegotiatedCodec(null), false);
    });

    it('should offer every version of its forms, the newest first, and only the text one on SSE', () => {
      const codec = protoarrayCodec();
      assert.deepEqual(codec.offers(), [TEXT, BINARY]);
      assert.deepEqual(protoarrayCodec({ forms: ['binary', 'text'] }).offers('ws'), [BINARY, TEXT]);
      assert.deepEqual(codec.offers('sse'), [TEXT]);
      assert.deepEqual(protoarrayCodec({ forms: ['binary'] }).offers('sse'), []);
    });

    it("should select by the server's own order of forms, whatever the offer's", () => {
      assert.equal(protoarrayCodec().select([BINARY, TEXT]), TEXT);
      assert.equal(protoarrayCodec({ forms: ['binary', 'text'] }).select([TEXT, BINARY]), BINARY);
      assert.equal(protoarrayCodec({ forms: ['binary'] }).select([TEXT]), null);
      assert.equal(protoarrayCodec().select([BINARY], 'sse'), null);
      assert.equal(protoarrayCodec().select(['pa.t.00000000']), null, 'a version this end does not know');
      assert.equal(protoarrayCodec().select([]), null);
      assert.equal(protoarrayCodec().select('pa.t.x'), null);
    });

    it('should open only a token it speaks', () => {
      const codec = protoarrayCodec({ forms: ['text'] });
      assert.equal(codec.speaks(TEXT), true);
      assert.equal(codec.speaks(BINARY), false);
      assert.equal(codec.speaks(42), false);
      const opened = codec.open(TEXT);
      assert.equal(opened.negotiated, true);
      assert.equal(opened.token, TEXT);
      assert.equal(opened.form, 'text');
      assert.equal(opened.contentType, 'application/x-protoarray');
      assert.throws(() => codec.open(BINARY), ConfigError);
      assert.equal(protoarrayCodec().open(BINARY).contentType, 'application/x-protoarray');
    });
  });

  describe('the options', () => {
    it('should refuse forms that are not text and binary, once each', () => {
      for (const forms of [[], ['json'], ['text', 'text'], 'text']) {
        assert.throws(() => protoarrayCodec({ forms }), ConfigError, JSON.stringify(forms));
      }
      assert.throws(() => protoarrayCodec(null), ConfigError);
    });

    it('should refuse an injection that is not protoarray, and binary without it', () => {
      assert.throws(() => protoarrayCodec({ protoarray: {} }), /require\('@alexify\/protoarray'\)/);
      assert.throws(() => protoarrayCodec({ protoarray, binary: {} }), /protoarray\/binary/);
      assert.throws(() => protoarrayCodec({ binary: binaryWire }), /inject protoarray too/);
      assert.throws(
        () => protoarrayCodec({ protoarray, forms: ['binary'] }),
        /binary form of an injected protoarray needs binary/,
      );
    });

    it('should speak only text with an injected protoarray and no binary wire', () => {
      const codec = protoarrayCodec({ protoarray });
      assert.deepEqual(codec.forms, ['text']);
      assert.deepEqual(codec.offers(), [TEXT]);
    });

    it('should refuse an injected protoarray that reads the envelope as another wire', () => {
      const other = { Schema: { from: () => ({ id: 'deadbeef' }) } };
      assert.throws(() => protoarrayCodec({ protoarray: other }).open(TEXT), /reads envelope .* as deadbeef/);
    });

    // protoarray 3.1's `strings: 'utf8'` writes a long string of the binary
    // wire as UTF-8, which every reader reads; 3.0 refuses the option, and
    // `code` is what the injected protoarray throws when it is asked for it.
    const recording = (code = null) => {
      const asked = [];
      const from = (source, options) => {
        asked.push(options?.strings ?? null);
        if (options !== undefined && code !== null) throw Object.assign(new TypeError('refused'), { code });
        return protoarray.Schema.from(source);
      };
      return { asked, injected: { Schema: { from } } };
    };

    it("should ask an injected protoarray for strings: 'utf8' on the binary wire only", () => {
      const { asked, injected } = recording();
      const codec = protoarrayCodec({ protoarray: injected, binary: binaryWire });
      const binary = codec.open(BINARY);
      assert.deepEqual(asked, [null, 'utf8'], 'the envelope of the text form as it is, of the binary one in UTF-8');
      assert.deepEqual(plain(binary.decode(binary.encode(CORPUS[0]))), expected(CORPUS[0]));
      assert.notEqual(codec.compile(history.text.at(-1).snapshot), null);
      assert.equal(asked.at(-1), 'utf8', 'a typed payload of the binary wire too');
      assert.notEqual(protoarrayCodec({ protoarray: injected }).compile(history.binary.at(-1).snapshot), null);
      assert.equal(asked.at(-1), null, 'and not where there is no binary wire');
    });

    it('should do without the option where the injected protoarray refuses it, and throw any other error', () => {
      const { asked, injected } = recording('ALX_ERR_INVALID_OPTIONS');
      const binary = protoarrayCodec({ protoarray: injected, binary: binaryWire }).open(BINARY);
      assert.deepEqual(asked, [null, 'utf8', null]);
      assert.deepEqual(plain(binary.decode(binary.encode(CORPUS[0]))), expected(CORPUS[0]));
      const broken = recording('ALX_ERR_INVALID_SNAPSHOT').injected;
      assert.throws(() => protoarrayCodec({ protoarray: broken, binary: binaryWire }).open(BINARY), {
        message: 'refused',
      });
    });
  });

  for (const [backend, make] of BACKENDS) {
    describe(`the wire (${backend})`, () => {
      for (const token of [TEXT, BINARY]) {
        const codec = make().open(token);

        it(`should carry every packet of the protocol as it was (${codec.form})`, () => {
          for (const packet of CORPUS) {
            assert.deepEqual(plain(codec.decode(codec.encode(packet))), expected(packet), JSON.stringify(packet));
          }
        });

        it(`should carry a batch as one message, a batch of one included (${codec.form})`, () => {
          const decoded = codec.decode(codec.encode(CORPUS));
          assert.equal(decoded.length, CORPUS.length);
          for (let i = 0; i < CORPUS.length; i++) assert.deepEqual(plain(decoded[i]), expected(CORPUS[i]));
          const one = codec.decode(codec.encode([CORPUS[0]]));
          assert.ok(Array.isArray(one) && one.length === 1);
        });

        it(`should splice the payload a serializer wrote, leaving out what it left out (${codec.form})`, () => {
          const callback = { type: 'callback', id: '9', result: { a: 1, secret: 'x' } };
          const serialized = { field: 'result', payload: '{"a":1}', projected: true };
          assert.deepEqual(codec.decode(codec.encode(callback, serialized)).result, { a: 1 });
          const data = { type: 'data', id: 's', data: { a: 1, b: 2 } };
          const value = { field: 'data', payload: '{"b":2}', projected: true };
          assert.deepEqual(codec.decode(codec.encode(data, value)).data, { b: 2 });
          // A payload spliced past what the wire would have trimmed.
          const bare = { type: 'event', name: 'e' };
          assert.deepEqual(codec.decode(codec.encode(bare, { field: 'data', payload: '[1]' })).data, [1]);
        });

        it(`should hand a whole frame the Serialization stage wrote back as it is (${codec.form})`, () => {
          const frame = new Uint8Array([0, 1, 0, 0, 0, 0]);
          assert.equal(codec.encode({ type: 'callback', id: '1' }, { field: 'result', payload: frame }), frame);
        });

        it(`should carry bytes as an attachments frame whose header is its text wire (${codec.form})`, () => {
          const packet = { type: 'callback', id: '9', result: { name: 'a', file: new Uint8Array([1, 2, 3]) } };
          const frame = codec.encode(packet, null, true);
          assert.ok(frame instanceof Uint8Array);
          assert.deepEqual([frame[0], frame[1]], [0, 1]);
          const header = new TextDecoder().decode(frame.subarray(6, 6 + frame[5]));
          assert.ok(header.startsWith('[[2,"9"'), header);
          assert.deepEqual(codec.decode(frame).result, { name: 'a', file: new Uint8Array([1, 2, 3]) });
          const batch = codec.decode(codec.encode([packet, CORPUS[0]], null, true));
          assert.deepEqual(batch[0].result.file, new Uint8Array([1, 2, 3]));
          // Without frames, bytes are the JSON a typed array is.
          assert.deepEqual(codec.decode(codec.encode(packet)).result.file, { 0: 1, 1: 2, 2: 3 });
        });

        it(`should mark a typed payload, and refuse to read one of a key never agreed (${codec.form})`, () => {
          const typedWire = codec.form === 'text' ? ['x'] : new Uint8Array([2, 120]);
          const typed = codec.encode({ type: 'callback', id: '1', result: 'x' }, { field: 'result', typed: typedWire });
          const packet = codec.decode(typed);
          assert.equal(packet.type, 'callback');
          assert.equal(packet[Symbol.for('alexify.wrpc.typed')], true);
          assert.deepEqual(packet.result, typedWire);
          assert.throws(() => codec.payloads.read('r:users/hello', packet.result), /never agreed/);
        });
      }

      it('should write what the other backend writes', () => {
        const other = BACKENDS.find(([name]) => name !== backend)[1]();
        for (const token of [TEXT, BINARY]) {
          const mine = make().open(token);
          const theirs = other.open(token);
          for (const packet of CORPUS) assert.deepEqual(mine.encode(packet), theirs.encode(packet));
        }
      });
    });
  }

  describe('a message it did not write', () => {
    const text = protoarrayCodec().open(TEXT);
    const binary = protoarrayCodec().open(BINARY);

    it('should refuse text that is not a packet of the envelope', () => {
      for (const message of ['not json', '[99,"x"]', '[0,"1"]', '[[0,"1",42]]', '7', 'null', '[[0,"1"],{}]']) {
        assert.throws(() => text.decode(message), TypeError, message);
      }
      assert.deepEqual(text.decode('[]'), [], 'an empty batch is the dispatcher to refuse');
    });

    it('should read a JSON packet, or a batch of them, as it is', () => {
      assert.deepEqual(text.decode('{"type":"callback","id":"1","result":2}'), {
        type: 'callback',
        id: '1',
        result: 2,
      });
      assert.deepEqual(text.decode('[{"type":"pong"},{"type":"pong"}]'), [{ type: 'pong' }, { type: 'pong' }]);
      assert.deepEqual(binary.decode('{"type":"pong"}'), { type: 'pong' });
    });

    it('should read text that arrived as bytes, and refuse a frame of another kind', () => {
      const bytes = new TextEncoder().encode('[2,"1",5]');
      assert.deepEqual(plain(text.decode(bytes)), { type: 'callback', id: '1', result: 5 });
      assert.throws(() => text.decode(binary.encode(CORPUS[2])), /framed message of kind 7/);
      assert.throws(() => text.decode(new Uint8Array([0, 3, 1])), /kind 3/);
    });

    it('should refuse a binary frame cut short, padded, or lying about its counts', () => {
      const frame = binary.encode(CORPUS[0]);
      for (let end = 3; end < frame.length; end++) {
        assert.throws(() => binary.decode(frame.subarray(0, end)), TypeError, `cut at ${end}`);
      }
      const padded = new Uint8Array(frame.length + 1);
      padded.set(frame);
      assert.throws(() => binary.decode(padded), /bytes past the last packet/);
      assert.throws(() => binary.decode(new Uint8Array([0, 7, 200, 1])), /batch count past the frame/);
      assert.throws(() => binary.decode(new Uint8Array([0, 7, 255, 255, 255, 255, 255, 1])), /past five bytes/);
      assert.throws(() => binary.decode(new Uint8Array([0, 7])), /truncated length/);
    });

    it('should refuse a payload on a kind that has none, and one that is not JSON', () => {
      const ping = binary.encode({ type: 'ping' });
      const withPayload = new Uint8Array([...ping.subarray(0, ping.length - 1), 2, 0x31]);
      assert.throws(() => binary.decode(withPayload), /a payload on a ping/);
      const callback = binary.encode({ type: 'callback', id: '1', result: 1 });
      const broken = callback.slice();
      broken[broken.length - 1] = 0x7b;
      assert.throws(() => binary.decode(broken), /payload is not JSON/);
    });
  });

  describe('the envelope', () => {
    it('should be what scripts/protoarray-envelope.js writes', () => {
      const fs = require('node:fs');
      const path = require('node:path');
      const { build } = require('../../scripts/protoarray-envelope.js');
      const { snapshots, envelope } = build();
      const root = path.join(__dirname, '../../src/protoarray');
      assert.equal(fs.readFileSync(path.join(root, 'snapshots.js'), 'utf8'), snapshots);
      assert.equal(fs.readFileSync(path.join(root, 'envelope.js'), 'utf8'), envelope);
    });

    it('should only ever append: each version reads and writes the one before it', () => {
      const { compatible } = require('@alexify/protoarray/evolve');
      for (const form of ['text', 'binary']) {
        const versions = history[form];
        for (let i = 1; i < versions.length; i++) {
          const result = compatible(
            protoarray.Schema.from(versions[i - 1].snapshot),
            protoarray.Schema.from(versions[i].snapshot),
            { strict: true },
          );
          assert.equal(result.ok, true, `${form} ${i}: ${JSON.stringify(result.problems)}`);
        }
        for (const { id, snapshot } of versions) assert.equal(protoarray.Schema.from(snapshot).id, id);
      }
    });

    it('should give the binary envelope the fields of the text one, its payload aside', () => {
      for (let version = 0; version < history.text.length; version++) {
        const text = history.text[version].snapshot.entities.Packet.type.union;
        const binary = history.binary[version].snapshot.entities.Envelope.type.union;
        assert.equal(text.length, binary.length);
        for (let i = 0; i < text.length; i++) {
          const kinds = text[i].schema.type.enum;
          const field = PAYLOADS[kinds[0]];
          const keys = Object.keys(text[i].schema).filter((key) => key !== field);
          assert.deepEqual(Object.keys(binary[i].schema), keys, kinds.join());
        }
      }
    });
  });
});
