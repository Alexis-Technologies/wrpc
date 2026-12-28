'use strict';

// The protoarray codec over a WebSocket: negotiated on the subprotocol, in
// both forms, over both engines, and JSON wherever one end offers nothing
// in common — while every field wRPC sends comes back as it went (the
// census below).

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { Blob } = require('node:buffer');
const zlib = require('node:zlib');

const { defineRouter, procedure } = require('../../index.js');
const { createUwsEngine } = require('../../src/adapters/uws.js');
const { createNodeEngine } = require('../../src/engine/index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const {
  FRAME_MARK,
  FRAME_ATTACHMENTS,
  FRAME_PACKET_COMPRESSED,
  FRAME_CHUNK_COMPRESSED,
  FRAME_PROTOARRAY,
} = require('../../src/wire.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { spyInbound } = require('../helpers/frames.js');
const { requireUws } = require('../adapters/boots.js');

const PAYLOADS = { call: 'args', subscribe: 'args', callback: 'result', event: 'data', data: 'data' };

// A codec whose connections check every packet they write against what it
// reads back as: a field the envelope has no place for would be dropped
// here, silently, and the census says which.
const census = (options) => {
  const codec = protoarrayCodec(options);
  const misses = [];
  const seen = new Set();
  const check = (packet, decoded) => {
    if (packet === null || typeof packet !== 'object' || Array.isArray(packet)) return;
    seen.add(packet.type);
    for (const key of Object.keys(packet)) {
      if (packet[key] === undefined || key === PAYLOADS[packet.type]) continue;
      if (JSON.stringify(decoded[key]) !== JSON.stringify(packet[key])) misses.push(`${packet.type}.${key}`);
    }
  };
  return {
    ...codec,
    misses,
    seen,
    open(token) {
      const opened = codec.open(token);
      return {
        ...opened,
        encode(value, serialized = null, frames = false) {
          const out = opened.encode(value, serialized, frames);
          const back = opened.decode(out);
          if (Array.isArray(value)) value.forEach((packet, i) => check(packet, back[i]));
          else check(value, back);
          return out;
        },
      };
    },
  };
};

const router = () =>
  defineRouter({
    test: {
      echo: procedure({ access: 'public', handler: async (_context, args) => args }),
      nothing: procedure({ access: 'public', handler: async () => undefined }),
      empty: procedure({ access: 'public', handler: async () => null }),
      file: procedure({ access: 'public', handler: async () => ({ name: 'f', bytes: new Uint8Array([1, 2, 3]) }) }),
      fail: procedure({
        access: 'public',
        handler: async () => {
          const error = new Error('Boom');
          error.code = 418;
          throw error;
        },
      }),
      projected: procedure({
        access: 'public',
        schema: { response: { 200: { type: 'object', properties: { kept: { type: 'string' } } } } },
        serializerCompiler: () => (value) => JSON.stringify({ kept: value.kept }),
        handler: async () => ({ kept: 'yes', dropped: 'no' }),
      }),
      notify: procedure({
        access: 'public',
        handler: async (context) => {
          context.client.sendEvent('test/ping', { ping: true });
          return { ok: true };
        },
      }),
      shout: procedure({
        access: 'public',
        handler: async (context, { room }) => ({ sent: context.server.to(room).emit('test/room', { room }) }),
      }),
      join: procedure({
        access: 'public',
        handler: async (context, { room }) => void context.client.join(room),
      }),
      readUpload: procedure({
        access: 'public',
        handler: async (context, { id }) => {
          const stream = context.client.getStream(id);
          const chunks = [];
          for await (const chunk of stream) chunks.push(Buffer.from(chunk));
          return { name: stream.name, data: Buffer.concat(chunks).toString('utf8') };
        },
      }),
      download: procedure({
        access: 'public',
        handler: async (context) => {
          const payload = Buffer.from('payload from the server');
          const stream = context.client.createStream('down', payload.length);
          queueMicrotask(() => {
            stream.write(payload);
            stream.end();
          });
          return { id: stream.id };
        },
      }),
      count: procedure({
        access: 'public',
        handler: async function* (_context, { to }) {
          for (let n = 1; n <= to; n++) yield { n };
        },
      }),
    },
    on: {},
  });

const codecOf = (server) => {
  const [client] = server.rpc.clients;
  return client.codec?.token ?? null;
};

const ENGINES = [
  ['node engine', () => createNodeEngine(), false],
  ['uws engine', () => createUwsEngine({ uws: requireUws() }), !requireUws() && 'uWebSockets.js unavailable'],
];

describe('the protoarray codec over a WebSocket', () => {
  for (const [engineName, engine, skip] of ENGINES) {
    for (const forms of [['text'], ['binary']]) {
      describe(`${forms[0]} form, ${engineName}`, () => {
        it('should agree on the form the server prefers, and carry every kind of traffic', { skip }, async (t) => {
          const serverCodec = census({ forms: forms[0] === 'text' ? ['text', 'binary'] : ['binary', 'text'] });
          const clientCodec = census({ forms: ['text', 'binary'] });
          const { server, url } = await bootServer(t, { router: router(), codec: serverCodec, engine: engine() });
          const client = await connectClient(t, url, { codec: clientCodec });
          await client.load('test');
          assert.equal(codecOf(server).slice(0, 4), `pa.${forms[0][0]}`);
          assert.equal(client.revision, 2);

          assert.deepEqual(await client.api.test.echo({ a: 1, nested: { b: [1, 'x'] } }), {
            a: 1,
            nested: { b: [1, 'x'] },
          });
          assert.equal(await client.api.test.nothing(), null, 'an answer with no result arrives as null');
          assert.equal(await client.api.test.empty(), null);
          assert.deepEqual(await client.api.test.projected(), { kept: 'yes' }, "the serializer's JSON, spliced");
          await assert.rejects(client.api.test.fail(), (error) => error.code === 418 && error.message === 'Boom');
          const file = await client.api.test.file();
          assert.deepEqual(file.bytes, new Uint8Array([1, 2, 3]));
          const sent = new Uint8Array([9, 8, 7]);
          assert.deepEqual((await client.api.test.echo({ sent })).sent, sent, 'bytes up, as an attachments frame');

          const ping = new Promise((resolve) => client.api.test.on('ping', resolve));
          await client.api.test.notify();
          assert.deepEqual(await ping, { ping: true });

          const seen = [];
          for await (const value of client.api.test.count.iterate({ to: 3 })) seen.push(value);
          assert.deepEqual(seen, [{ n: 1 }, { n: 2 }, { n: 3 }]);

          const [peer] = server.rpc.clients;
          client.respond('test/confirm', async (data) => ({ got: data.q }));
          assert.deepEqual(await peer.ask('test/confirm', { q: 42 }), { got: 42 });

          const blob = new Blob(['binary payload travelling up']);
          blob.name = 'up';
          const uploader = client.createBlobUploader(blob);
          const uploading = client.api.test.readUpload({ id: uploader.id });
          await uploader.upload();
          assert.deepEqual(await uploading, { name: 'up', data: 'binary payload travelling up' });
          const { id } = await client.api.test.download();
          assert.equal(await (await client.getStream(id).toBlob()).text(), 'payload from the server');

          assert.deepEqual(serverCodec.misses, [], 'every field the server wrote');
          assert.deepEqual(clientCodec.misses, [], 'every field the client wrote');
          for (const type of ['callback', 'event', 'data', 'end', 'stream']) {
            assert.ok(serverCodec.seen.has(type), type);
          }
          for (const type of ['call', 'subscribe', 'callback', 'stream']) assert.ok(clientCodec.seen.has(type), type);
        });

        it('should batch calls in the form, as one message', { skip }, async (t) => {
          const { url } = await bootServer(t, {
            router: router(),
            codec: protoarrayCodec({ forms }),
            engine: engine(),
          });
          // What the client's connection encoded: a packet each, or a batch.
          const encoded = [];
          const inner = protoarrayCodec({ forms });
          const counting = {
            ...inner,
            open(token) {
              const opened = inner.open(token);
              return {
                ...opened,
                encode(value, serialized = null, frames = false) {
                  encoded.push(Array.isArray(value) ? 'batch' : value.type);
                  return opened.encode(value, serialized, frames);
                },
              };
            },
          };
          const client = await connectClient(t, url, { codec: counting, batch: true });
          await client.load('test');
          encoded.length = 0;
          const answers = await Promise.all([client.api.test.echo({ n: 1 }), client.api.test.echo({ n: 2 })]);
          assert.deepEqual(answers, [{ n: 1 }, { n: 2 }]);
          // The text form frames a batch as JSON does — an array of its
          // packets — so the texts written as the calls were queued ARE the
          // batch; the binary form's frame is written from the packets.
          const expected = forms[0] === 'text' ? ['call', 'call'] : ['call', 'call', 'batch'];
          assert.deepEqual(encoded, expected);
        });
      });
    }
  }

  describe('a room of mixed connections', () => {
    it('should reach each member in the form it agreed on', async (t) => {
      const { server, url } = await bootServer(t, { router: router(), codec: protoarrayCodec() });
      const clients = await Promise.all([
        connectClient(t, url),
        connectClient(t, url, { codec: protoarrayCodec({ forms: ['text'] }) }),
        connectClient(t, url, { codec: protoarrayCodec({ forms: ['binary'] }) }),
        connectClient(t, url, { attachments: false }),
      ]);
      const heard = [];
      for (const client of clients) {
        await client.load('test');
        await client.api.test.join({ room: 'r' });
        client.api.test.on('room', (data) => heard.push(data.room));
      }
      const tokens = [...server.rpc.clients].map((client) => client.codec?.token?.slice(0, 4) ?? 'json').sort();
      assert.deepEqual(tokens, ['json', 'json', 'pa.b', 'pa.t']);
      assert.deepEqual(await clients[0].api.test.shout({ room: 'r' }), { sent: 4 });
      await waitFor(() => heard.length === 4, 'every member heard the event');
      assert.deepEqual(heard, ['r', 'r', 'r', 'r']);
    });
  });

  describe('falling back to JSON', () => {
    it('should speak JSON to a client that offers no codec', async (t) => {
      const { server, url } = await bootServer(t, { router: router(), codec: protoarrayCodec() });
      const client = await connectClient(t, url);
      await client.load('test');
      assert.deepEqual(await client.api.test.echo({ a: 1 }), { a: 1 });
      assert.equal(await client.api.test.nothing(), undefined, 'JSON leaves an absent result absent');
      assert.equal(codecOf(server), null);
      assert.equal(client.revision, 2);
    });

    it('should speak JSON to a server with no codec, and with none in common', async (t) => {
      for (const [serverOptions, clientForms] of [
        [{}, ['text', 'binary']],
        [{ codec: protoarrayCodec({ forms: ['binary'] }) }, ['text']],
      ]) {
        const { server, url } = await bootServer(t, { router: router(), ...serverOptions });
        const client = await connectClient(t, url, { codec: protoarrayCodec({ forms: clientForms }) });
        await client.load('test');
        assert.deepEqual(await client.api.test.echo({ a: 1 }), { a: 1 });
        assert.equal(codecOf(server), null);
      }
    });

    it("should keep a codec's tokens from an application that negotiates on its own", async (t) => {
      const offers = [];
      const handleProtocols = (offered) => {
        offers.push(...offered);
        return offered.find((name) => name === 'wrpc.v2') ?? false;
      };
      const { server, url } = await bootServer(t, {
        router: router(),
        codec: protoarrayCodec(),
        ws: { handleProtocols },
      });
      const client = await connectClient(t, url, { codec: protoarrayCodec() });
      await client.load('test');
      assert.deepEqual(await client.api.test.echo({ a: 1 }), { a: 1 });
      assert.deepEqual(offers, ['wrpc.v2', 'wrpc.v1']);
      assert.equal(codecOf(server), null);
    });

    it('should leave a server with attachments: false on JSON', async (t) => {
      const { server, url } = await bootServer(t, { router: router(), codec: protoarrayCodec(), attachments: false });
      const client = await connectClient(t, url, { codec: protoarrayCodec() });
      await client.load('test');
      assert.deepEqual(await client.api.test.echo({ a: 1 }), { a: 1 });
      assert.equal(codecOf(server), null);
      assert.equal(client.revision, 1);
    });
  });

  // Asserted on the wire: a client that never heard the server agree answers
  // every call all the same, and the server's half says it agreed.
  describe('per-message compression', () => {
    const rows = (count) => Array.from({ length: count }, (_, i) => ({ id: i, name: `user ${i}`, role: 'member' }));

    for (const [engineName, engine, skip] of ENGINES) {
      for (const form of ['text', 'binary']) {
        // What the codec's own message starts with, and the kind it travels
        // under once compressed: a text message is a packet, bytes are not.
        const kind = form === 'text' ? FRAME_PACKET_COMPRESSED : FRAME_CHUNK_COMPRESSED;
        const isOwn = (bytes) =>
          form === 'text' ? bytes[0] === 0x5b : bytes[0] === FRAME_MARK && bytes[1] === FRAME_PROTOARRAY;

        const pair = async (t, serverOptions = {}, clientOptions = {}) => {
          const codec = protoarrayCodec({ forms: [form] });
          const options = { router: router(), codec, compression: true, engine: engine(), ...serverOptions };
          const { server, url } = await bootServer(t, options);
          const { frames } = spyInbound(server);
          const client = await connectClient(t, url, {
            codec: protoarrayCodec({ forms: [form] }),
            compression: true,
            ...clientOptions,
          });
          // The offer is the first message of the connection, so an answered
          // load() is behind the pong. The server's own `compression` is not
          // worth waiting for: it is set before the pong has left.
          await client.load('test');
          assert.equal(codecOf(server).slice(0, 4), `pa.${form[0]}`);
          frames.length = 0;
          return { client, frames };
        };

        // The one frame a call left as: under the kind, a fifth of what it
        // holds at most, and the codec's own message inside.
        const inflated = (frames, plain) => {
          assert.equal(frames.length, 1);
          const { isBinary, bytes } = frames[0];
          assert.equal(isBinary, true);
          assert.deepEqual([bytes[0], bytes[1]], [FRAME_MARK, kind]);
          assert.ok(bytes.length * 5 < plain, `${bytes.length} B on the wire for ${plain} B`);
          return zlib.inflateRawSync(bytes.subarray(2));
        };

        describe(`${form} form, ${engineName}`, () => {
          it('should compress a call past the threshold, and leave a small one as it is', { skip }, async (t) => {
            const { client, frames } = await pair(t);
            const args = { rows: rows(600) };
            assert.deepEqual(await client.api.test.echo(args), args);
            assert.ok(isOwn(inflated(frames, JSON.stringify(args).length)));

            frames.length = 0;
            assert.deepEqual(await client.api.test.echo({ a: 1 }), { a: 1 });
            assert.equal(frames.length, 1);
            assert.ok(isOwn(frames[0].bytes), 'a call under the threshold was marked');
          });

          it('should compress a batch as the one message it is', { skip }, async (t) => {
            const { client, frames } = await pair(t, {}, { batch: true });
            const args = [{ rows: rows(300) }, { rows: rows(200) }];
            assert.deepEqual(await Promise.all(args.map((one) => client.api.test.echo(one))), args);
            assert.ok(isOwn(inflated(frames, JSON.stringify(args).length)));
          });

          it('should compress a packet that holds bytes', { skip }, async (t) => {
            const { client, frames } = await pair(t);
            const sent = new Uint8Array(20_000).fill(7);
            assert.deepEqual((await client.api.test.echo({ sent })).sent, sent);
            // An attachments frame is bytes in either form.
            assert.equal(frames.length, 1);
            const { bytes } = frames[0];
            assert.deepEqual([bytes[0], bytes[1]], [FRAME_MARK, FRAME_CHUNK_COMPRESSED]);
            assert.ok(bytes.length < 1000, `${bytes.length} B on the wire for 20 KB of one byte`);
            const frame = zlib.inflateRawSync(bytes.subarray(2));
            assert.deepEqual([frame[0], frame[1]], [FRAME_MARK, FRAME_ATTACHMENTS]);
          });

          it('should send its frames plain to a server without the option', { skip }, async (t) => {
            const { client, frames } = await pair(t, { compression: false });
            const args = { rows: rows(600) };
            assert.deepEqual(await client.api.test.echo(args), args);
            assert.equal(frames.length, 1);
            assert.ok(isOwn(frames[0].bytes), 'compressed for a server that agreed on nothing');
          });
        });
      }
    }
  });
});
