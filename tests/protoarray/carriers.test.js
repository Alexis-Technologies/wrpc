'use strict';

// The protoarray codec on the carriers past the WebSocket, each negotiated
// its own way (protocol.md#packet-codecs): packet-mode HTTP (`wrpc-codec`
// on a response, the token in a body's Content-Type), SSE (the query of the
// event stream, `codec` on its ready frame — the text form only), a worker
// port (`codec` on its first ping and pong), WebTransport (`codec` in the
// capabilities each end sends first) and a WebRTC link (`codec` in each
// description's caps, a list per half of a peer).

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { RpcServer, defineRouter, procedure } = require('../../index.js');
const { MemoryBroker, attachBrokerRpc, ClientBrokerTransport } = require('../../src/broker/index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
const { WrpcPeer } = require('../../src/webrtc/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { MIB, drain, outcome } = require('../helpers/streams.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { createFakeRtc } = require('../webrtc/fake-rtc.js');
const { FakeSignalHub } = require('../webrtc/fake-signal-hub.js');
const { ClientEventTransport } = require('../../src/worker/index.js');

const router = () =>
  defineRouter({
    test: {
      echo: procedure({ access: 'public', handler: async (_context, args) => args }),
      notify: procedure({
        access: 'public',
        handler: async (context) => {
          context.client.sendEvent('test/ping', { ping: true });
          return true;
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
      upload: procedure({
        access: 'public',
        handler: async (context, { id }) => drain(context.client.getStream(id)),
      }),
      count: procedure({
        access: 'public',
        handler: async function* (_context, { to }) {
          for (let n = 1; n <= to; n++) yield { n };
        },
      }),
    },
  });

// What every carrier is put through, the way it is negotiated aside.
const exercise = async (client, { streams = true, bytes = true } = {}) => {
  await client.load('test');
  assert.deepEqual(await client.api.test.echo({ a: 1, nested: ['x'] }), { a: 1, nested: ['x'] });
  if (bytes) {
    const sent = new Uint8Array([9, 8, 7]);
    assert.deepEqual((await client.api.test.echo({ sent })).sent, sent);
  }
  const answers = await Promise.all([client.api.test.echo({ n: 1 }), client.api.test.echo({ n: 2 })]);
  assert.deepEqual(answers, [{ n: 1 }, { n: 2 }]);
  if (!client.persistent) return;
  const ping = new Promise((resolve) => client.api.test.on('ping', resolve));
  await client.api.test.notify();
  assert.deepEqual(await ping, { ping: true });
  const seen = [];
  for await (const value of client.api.test.count.iterate({ to: 2 })) seen.push(value);
  assert.deepEqual(seen, [{ n: 1 }, { n: 2 }]);
  if (!streams) return;
  const { id } = await client.api.test.download();
  assert.equal(await (await client.getStream(id).toBlob()).text(), 'payload from the server');
};

const tokensOf = (server) => [...server.rpc.clients].map((client) => client.codec?.token?.slice(0, 4) ?? 'json');

describe('the protoarray codec past the WebSocket', () => {
  for (const form of ['text', 'binary']) {
    describe(`${form} form`, () => {
      it('should be agreed on over packet-mode HTTP once a response said it, and named on every body', async (t) => {
        const { server, origin } = await bootServer(t, { router: router(), codec: protoarrayCodec({ forms: [form] }) });
        const types = [];
        const fetch = async (url, init) => {
          types.push(init.headers['Content-Type']);
          return globalThis.fetch(url, init);
        };
        const client = await connectClient(t, `${origin}/api`, { codec: protoarrayCodec(), fetch, batch: true });
        await exercise(client);
        assert.equal(types[0], 'application/json', 'the first request knows no codec yet');
        assert.ok(types.slice(1).every((type) => type.startsWith(`application/x-protoarray; codec=pa.${form[0]}.`)));
        assert.equal(client.codec.form, form);
        assert.equal(server.rpc.negotiatedCodec.forms[0], form);
      });

      it('should be agreed on over a worker port on its first ping', async (t) => {
        const { server } = await bootServer(t, { router: router(), codec: protoarrayCodec({ forms: [form] }) });
        const worker = {
          postMessage(message, transfer) {
            if (message?.type === 'wrpc:connect') server.rpc.attachPort(transfer[0]);
          },
        };
        const client = await connectClient(t, 'local:bridge', {
          transport: ClientEventTransport,
          worker,
          codec: protoarrayCodec(),
        });
        await exercise(client);
        assert.equal(client.codec.form, form);
        assert.deepEqual(tokensOf(server), [`pa.${form[0]}`]);
        // Past the megabyte a port takes before its writer waits for a pong,
        // which the far end writes in the codec.
        const up = client.createStream('blob', 4 * MIB);
        const answer = client.api.test.upload({ id: up.id });
        const sent = up.writeAll(new Uint8Array(4 * MIB)).then(() => up.end());
        const { status, value } = await outcome(Promise.all([answer, sent]), 5000);
        assert.deepEqual([status, value?.[0]], ['fulfilled', 4 * MIB]);
      });

      it('should be agreed on over WebTransport through the capabilities', async (t) => {
        const { server, url } = await bootServer(t, { router: router(), codec: protoarrayCodec({ forms: [form] }) });
        const world = createFakeWt();
        const acceptor = acceptSessions(server, world.sessions);
        t.after(() => acceptor.stop());
        const client = await connectClient(t, url, {
          transport: ClientWtTransport,
          wt: { WebTransport: world.WebTransport },
          codec: protoarrayCodec(),
        });
        await exercise(client);
        assert.equal(client.codec.form, form);
        assert.deepEqual(tokensOf(server), [`pa.${form[0]}`]);
      });

      it('should be agreed on over a broker session, on its hello and welcome', async (t) => {
        const broker = new MemoryBroker({ logger: false });
        t.after(() => broker.close());
        const rpc = new RpcServer({
          router: router(),
          logger: false,
          sse: false,
          codec: protoarrayCodec({ forms: [form] }),
        });
        const handle = await attachBrokerRpc(rpc, broker, { service: 'calc', logger: false });
        t.after(async () => {
          await handle.stop();
          await rpc.close();
        });
        const client = await connectClient(t, 'broker://calc', {
          transport: ClientBrokerTransport,
          broker,
          mode: 'session',
          codec: protoarrayCodec(),
        });
        await exercise(client);
        assert.equal(client.codec.form, form);
      });

      it('should be agreed on in each direction of a WebRTC link', async (t) => {
        const fake = createFakeRtc();
        const hub = new FakeSignalHub();
        t.after(() => fake.world.close());
        const peer = (id, forms) => {
          const instance = new WrpcPeer({
            router: router(),
            signaler: hub.signaler(id),
            rtc: fake.adapter,
            logger: false,
            host: { codec: protoarrayCodec({ forms }) },
            client: { heartbeat: false, reconnect: false, codec: protoarrayCodec() },
          });
          t.after(() => instance.close());
          return instance;
        };
        const a = peer('a', [form]);
        const b = peer('b', ['text', 'binary']);
        const ab = await a.connect('b');
        const ba = b.link('a');
        await ba.ready();
        await ab.load('test');
        await ba.load('test');
        assert.deepEqual(await ab.api.test.echo({ x: 1, sent: new Uint8Array([1]) }), {
          x: 1,
          sent: new Uint8Array([1]),
        });
        assert.deepEqual(await ba.api.test.echo({ y: 2 }), { y: 2 });
        // a's client meets b's host, which prefers text; b's client meets a's.
        // Each direction is its host's pick: a's client meets b's host, which
        // prefers text; b's client meets a's, which speaks only the form.
        assert.equal(ab.remote.codec.form, 'text');
        assert.equal(ba.client.codec.form, 'text', "b's host side picked what a's client did");
        assert.equal(ba.remote.codec.form, form);
        assert.equal(ab.client.codec.form, form);
      });
    });
  }

  it('should be agreed on over SSE in the text form, whatever the server prefers', async (t) => {
    const { server, origin } = await bootServer(t, {
      router: router(),
      codec: protoarrayCodec({ forms: ['binary', 'text'] }),
    });
    const client = await connectClient(t, `${origin}/api`, { transport: ClientSseTransport, codec: protoarrayCodec() });
    await exercise(client, { streams: false, bytes: false });
    assert.equal(client.codec.form, 'text');
    assert.deepEqual(tokensOf(server), ['pa.t']);
  });

  it('should fall back to JSON on HTTP when an instance does not read the codec', async (t) => {
    const coded = await bootServer(t, { router: router(), codec: protoarrayCodec() });
    const plain = await bootServer(t, { router: router() });
    let target = coded.origin;
    const fetch = (url, init) => globalThis.fetch(url.replace(coded.origin, target), init);
    const client = await connectClient(t, `${coded.origin}/api`, { codec: protoarrayCodec(), fetch });
    assert.deepEqual(await client.call('test/echo', { a: 1 }), { a: 1 });
    assert.equal(client.codec.form, 'text');
    target = plain.origin;
    assert.deepEqual(await client.call('test/echo', { a: 2 }), { a: 2 }, 'the same call again, as JSON');
    assert.equal(client.codec, null);
  });

  it('should count the connections that agreed on the codec, by carrier and form, and say each at debug', async (t) => {
    const { createMetrics, point } = require('../helpers/metrics.js');
    const { recorder } = require('../helpers/recorder.js');
    const { meter, collect, provider } = createMetrics();
    t.after(() => provider.shutdown());
    const log = recorder();
    const boots = { router: router(), codec: protoarrayCodec(), telemetry: { meter }, logger: log.writer };
    const { url, origin } = await bootServer(t, boots);
    const text = await connectClient(t, url, { codec: protoarrayCodec({ forms: ['text'] }) });
    const binary = await connectClient(t, url, { codec: protoarrayCodec({ forms: ['binary'] }) });
    const json = await connectClient(t, url);
    const http = await connectClient(t, `${origin}/api`, { codec: protoarrayCodec() });
    for (const client of [text, binary, json, http, http]) {
      assert.deepEqual(await client.call('test/echo', { a: 1 }), { a: 1 });
    }
    const exported = await collect();
    const counted = (form) =>
      point(
        exported,
        'wrpc.server.codecs',
        (attrs) => attrs['wrpc.transport'] === 'ws' && attrs['wrpc.codec'] === form,
      );
    assert.equal(counted('pa.t').value, 1);
    assert.equal(counted('pa.b').value, 1);
    // A request agrees on nothing that lasts: it is neither counted nor said.
    const codecs = exported.find((metric) => metric.descriptor.name === 'wrpc.server.codecs');
    assert.equal(codecs.dataPoints.length, 2);
    assert.deepEqual(
      log.all('codec.agreed').map((entry) => [entry.level, entry.carrier, entry.codec]),
      [
        ['debug', 'ws', 'pa.t'],
        ['debug', 'ws', 'pa.b'],
      ],
    );
  });

  it('should not read a codec body on a host that speaks revision 1, which offers none', async (t) => {
    // `attachments: false`: the host says no `wrpc-codec` and selects no
    // token — and used to read a body that named one all the same.
    const { origin } = await bootServer(t, { router: router(), codec: protoarrayCodec(), attachments: false });
    const [token] = protoarrayCodec().offers('http');
    const body = protoarrayCodec()
      .open(token)
      .encode({ type: 'call', id: 'a', method: 'test/echo', args: { a: 1 } });
    const res = await fetch(`${origin}/api`, {
      method: 'POST',
      headers: { 'content-type': `application/x-protoarray; codec=${token}` },
      body,
    });
    assert.equal(res.headers.get('wrpc-codec'), null);
    assert.equal(res.status, 415);
    // A client with the codec is simply answered in JSON there.
    const client = await connectClient(t, `${origin}/api`, { codec: protoarrayCodec() });
    assert.deepEqual(await client.call('test/echo', { a: 2 }), { a: 2 });
    assert.equal(client.codec, null);
  });

  // A call is sent again only where a server said it read none: a 415, or
  // answers of its own that name no call. A proxy's answer proves nothing —
  // the upstream may have run the call before the proxy gave up on it.
  const counting = () => {
    const state = { runs: 0 };
    const counted = defineRouter({
      pay: {
        charge: procedure({ access: 'public', handler: async () => ({ n: ++state.runs }) }),
      },
    });
    return { state, counted };
  };

  for (const [what, body, type] of [
    ['a page', 'upstream timed out', 'text/plain'],
    ['JSON of its own', '{"message":"Endpoint request timed out"}', 'application/json'],
  ]) {
    it(`should not send a call again when a gateway answers ${what} for a server that ran it`, async (t) => {
      const { state, counted } = counting();
      const { origin } = await bootServer(t, { router: counted, codec: protoarrayCodec() });
      let requests = 0;
      let failing = false;
      const fetch = async (url, init) => {
        requests++;
        const res = await globalThis.fetch(url, init);
        if (!failing) return res;
        await res.arrayBuffer();
        return new Response(body, { status: 504, headers: { 'content-type': type } });
      };
      const client = await connectClient(t, `${origin}/api`, { codec: protoarrayCodec(), fetch });
      client.on('error', () => {});
      await client.call('pay/charge', {});
      await client.call('pay/charge', {});
      assert.equal(client.codec.form, 'text');
      failing = true;
      requests = 0;
      await assert.rejects(client.call('pay/charge', {}), (error) => error.code === 504);
      assert.equal(state.runs, 3, 'the call behind the gateway ran once');
      assert.equal(requests, 1);
      // The gateway said nothing of the server behind it: the codec stays.
      failing = false;
      assert.deepEqual(await client.call('pay/charge', {}), { n: 4 });
      assert.equal(client.codec.form, 'text');
    });
  }

  it('should send a refused body again once, not for as long as it is refused', async (t) => {
    const { state, counted } = counting();
    const { origin } = await bootServer(t, { router: counted, codec: protoarrayCodec() });
    let requests = 0;
    let refusing = false;
    const fetch = async (url, init) => {
      requests++;
      if (!refusing) return globalThis.fetch(url, init);
      // An instance that refuses every body, and names the client's own token.
      const error = { type: 'callback', id: '', error: { message: 'Unsupported packet codec', code: 415 } };
      const headers = { 'content-type': 'application/json', 'wrpc-version': '2', 'wrpc-codec': TOKENS };
      return new Response(JSON.stringify(error), { status: 415, headers });
    };
    const TOKENS = protoarrayCodec().offers('http').join(', ');
    const client = await connectClient(t, `${origin}/api`, { codec: protoarrayCodec(), fetch, callTimeout: 30_000 });
    client.on('error', () => {});
    await client.call('pay/charge', {});
    await client.call('pay/charge', {});
    refusing = true;
    requests = 0;
    // Refused twice, the call fails with that status — at once, not at its timeout.
    await assert.rejects(client.call('pay/charge', {}), (error) => error.code === 415);
    assert.equal(requests, 2, 'the body, and the same packets once more');
    assert.equal(state.runs, 2);
  });
});
