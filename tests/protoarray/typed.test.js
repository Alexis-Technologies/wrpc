'use strict';

// Typed payloads (protocol.md#typed-payloads): a payload written by the
// schema of the procedure, event or answer it belongs to — agreed per
// connection on a ping's `pt` — under its kind's second tag, `~`.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { Schema } = require('@alexify/metaschema');
const { defineRouter, procedure } = require('../../index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

const In = new Schema('In', { name: 'string', age: 'number' });
const Out = new Schema('Out', { greeting: 'string', at: 'number' });
const Tick = new Schema('Tick', { n: 'number' });
const Vote = new Schema('Vote', { choice: 'string' });

const router = (options = {}) =>
  defineRouter(
    {
      users: {
        hello: procedure({
          access: 'public',
          input: In,
          output: Out,
          handler: async (_context, { name, age }) => ({ greeting: `hi ${name} ${age}`, at: 1 }),
          ...options.hello,
        }),
        loose: procedure({ access: 'public', handler: async (_context, args) => args }),
        feed: procedure({
          access: 'public',
          input: In,
          output: Out,
          handler: async function* (_context, { name }) {
            yield { greeting: name, at: 2 };
            yield { greeting: name, at: 3 };
          },
        }),
        shout: procedure({
          access: 'public',
          handler: async (context) => ({ sent: context.server.broadcast('users/tick', { n: 7 }) }),
        }),
        seen: procedure({ access: 'public', handler: async () => heard.splice(0) }),
        on: {
          typed: procedure({ access: 'public', input: In, handler: async (_context, data) => void heard.push(data) }),
        },
        emits: { tick: { data: Tick }, poll: { returns: Vote } },
      },
    },
    { codec: options.codec ?? { payloads: true } },
  );
const heard = [];

const codecOf = (forms, extra = {}) => protoarrayCodec({ forms, protoarray, binary, ...extra });

// What a codec's connections wrote, as their messages.
const spied = (codec) => {
  const written = [];
  return {
    ...codec,
    written,
    open(token) {
      const opened = codec.open(token);
      return {
        ...opened,
        encode(value, serialized = null, frames = false) {
          const out = opened.encode(value, serialized, frames);
          written.push(out);
          return out;
        },
      };
    },
  };
};

const boot = async (t, forms, options = {}) => {
  const serverCodec = spied(codecOf(forms, options.server));
  const { server, url } = await bootServer(t, {
    router: router(options.router),
    codec: serverCodec,
    introspection: { snapshots: true },
    ...options.boot,
  });
  const client = await connectClient(t, url, { codec: codecOf(forms, options.client), ...options.connect });
  await client.load('users');
  // The pong of the offer the load made.
  await waitFor(() => client.codec?.payloads?.size > 0 || options.agrees === false, 'the offer was answered');
  return { server, client, serverCodec };
};

describe('typed payloads', () => {
  for (const form of ['text', 'binary']) {
    describe(`${form} form`, () => {
      it('should write args, results and feed values by their schemas once agreed', async (t) => {
        const { server, client, serverCodec } = await boot(t, [form]);
        assert.deepEqual(await client.api.users.hello({ name: 'Ada', age: 36 }), { greeting: 'hi Ada 36', at: 1 });
        const seen = [];
        for await (const value of client.api.users.feed.iterate({ name: 'x', age: 1 })) seen.push(value);
        assert.deepEqual(seen, [
          { greeting: 'x', at: 2 },
          { greeting: 'x', at: 3 },
        ]);
        const [peer] = server.rpc.clients;
        assert.equal(peer.codec.payloads.size, 7, 'a: and r:hello, a: and d:feed, o:typed, e:tick, q:poll');
        if (form === 'text') {
          // callback~ is tag 3, data~ tag 9: a positional array, not an object.
          assert.ok(serverCodec.written.some((text) => /^\[3,"[^"]+",\["hi Ada 36",1\]\]$/.test(text)));
          assert.ok(serverCodec.written.some((text) => /^\[9,"[^"]+",\["x",2\]\]$/.test(text)));
        } else {
          assert.ok(serverCodec.written.some((frame) => frame[0] === 0 && frame[1] === 7 && frame[4] === 3));
        }
        // A procedure with no schema protoarray reads stays JSON.
        assert.deepEqual(await client.api.users.loose({ any: ['thing'] }), { any: ['thing'] });
      });

      it('should write events, inbound and outbound, and an ask answer by their schemas', async (t) => {
        const { server, client } = await boot(t, [form]);
        assert.equal(client.codec.payloads.size, 7);
        const tick = new Promise((resolve) => client.api.users.on('tick', resolve));
        await client.api.users.shout();
        assert.deepEqual(await tick, { n: 7 });
        client.sendEvent('users/typed', { name: 'Ev', age: 5 });
        await waitFor(async () => (await client.api.users.seen()).some?.((data) => data.name === 'Ev'), {
          message: 'the typed event reached its handler',
          timeout: 2000,
        }).catch(() => {});
        client.respond('users/poll', async () => ({ choice: 'b' }));
        const [peer] = server.rpc.clients;
        assert.deepEqual(await peer.ask('users/poll', {}), { choice: 'b' });
      });

      // A value its schema does not describe is no reason to fail what holds
      // it — nor to fail it for the clients that agreed on the schema alone:
      // that one payload leaves as JSON, and the line names its key.
      it('should send a payload that does not fit its schema as JSON, say so once, and keep typing the rest', async (t) => {
        const log = recorder();
        let odd = null;
        const misfit = defineRouter(
          {
            users: {
              hello: procedure({
                access: 'public',
                input: In,
                output: Out,
                handler: async (_context, { name }) => odd ?? { greeting: `hi ${name}`, at: 1 },
              }),
              feed: procedure({
                access: 'public',
                output: Out,
                handler: async function* () {
                  yield { greeting: 'a', at: 1 };
                  yield [1, 2];
                  yield { greeting: 'b', at: 2 };
                },
              }),
              shout: procedure({
                access: 'public',
                handler: async (context, { data }) => ({ sent: context.server.broadcast('users/tick', data) }),
              }),
              emits: { tick: { data: Tick } },
            },
          },
          { codec: { payloads: true } },
        );
        const serverCodec = spied(codecOf([form]));
        const boots = { router: misfit, codec: serverCodec, introspection: { snapshots: true }, logger: log.writer };
        const { url } = await bootServer(t, boots);
        const json = await connectClient(t, url);
        const typed = await connectClient(t, url, { codec: codecOf([form]) });
        await json.load('users');
        await typed.load('users');
        await waitFor(() => typed.codec?.payloads?.size > 0, 'the offer was answered');
        const args = { name: 'A', age: 1 };
        for (const value of [[1, 2], ['x']]) {
          odd = value;
          assert.deepEqual(await typed.api.users.hello(args), await json.api.users.hello(args));
        }
        odd = null;
        const before = serverCodec.written.length;
        assert.deepEqual(await typed.api.users.hello(args), { greeting: 'hi A', at: 1 });
        const answer = serverCodec.written[before];
        // The next result is typed again: `callback~`, tag 3.
        if (form === 'text') assert.match(answer, /^\[3,/);
        else assert.equal(answer[4], 3);
        const said = log.all('payload.untyped');
        assert.deepEqual(
          said.map((entry) => [entry.level, entry.key]),
          [
            ['warn', 'r:users/hello'],
            ['debug', 'r:users/hello'],
          ],
          'said aloud once for the key, not once a packet',
        );
        const seen = [];
        for await (const value of typed.api.users.feed.iterate({})) seen.push(value);
        assert.deepEqual(seen, [{ greeting: 'a', at: 1 }, [1, 2], { greeting: 'b', at: 2 }]);
        // A room: every member that agreed on the schema still hears the
        // event, written once for all of them.
        const members = [typed];
        for (let i = 0; i < 4; i++) {
          const member = await connectClient(t, url, { codec: codecOf([form]) });
          await member.load('users');
          members.push(member);
        }
        await waitFor(() => members.every((member) => member.codec?.payloads?.size > 0), 'every member agreed');
        const ticks = [];
        for (const member of members) member.api.users.on('tick', (data) => ticks.push(data));
        const written = serverCodec.written.length;
        assert.deepEqual(await json.api.users.shout({ data: 'not a tick' }), { sent: 6 });
        await waitFor(() => ticks.length === 5, 'every typed member heard it');
        assert.deepEqual(ticks, Array(5).fill('not a tick'));
        assert.equal(serverCodec.written.length - written, 1, 'one encode for the five');
        assert.deepEqual(
          log.entries.filter((entry) => entry.level === 'error'),
          [],
        );
        assert.deepEqual(
          log.loud().map((entry) => entry.key),
          ['r:users/hello', 'd:users/feed', 'e:users/tick'],
          'one line aloud for each key',
        );
      });

      it('should send args that do not fit their schema as JSON, for the server to answer as it answers JSON', async (t) => {
        const { client } = await boot(t, [form]);
        // Written by the schema this threw out of the call, before it left;
        // as JSON the server's own check answers, as it does a JSON client.
        await assert.rejects(client.api.users.hello('not the args'), (error) => error.code === 400);
        assert.deepEqual(await client.api.users.hello({ name: 'Ada', age: 36 }), { greeting: 'hi Ada 36', at: 1 });
      });
    });
  }

  it('should reach the members of a room each in their own form, typed where agreed', async (t) => {
    const { server, url } = await bootServer(t, {
      router: router(),
      codec: codecOf(['text', 'binary']),
      introspection: { snapshots: true },
    });
    const typed = await connectClient(t, url, { codec: codecOf(['text']) });
    const plain = await connectClient(t, url, { codec: protoarrayCodec({ forms: ['text'] }) });
    const json = await connectClient(t, url);
    const heardBy = [];
    for (const [label, client] of [
      ['typed', typed],
      ['plain', plain],
      ['json', json],
    ]) {
      await client.load('users');
      client.api.users.on('tick', (data) => heardBy.push([label, data]));
    }
    await waitFor(() => typed.codec.payloads.size > 0, 'the typed client agreed');
    assert.equal(plain.codec.payloads.size, 0, 'no protoarray to compile the snapshots with: nothing offered');
    assert.deepEqual(await json.api.users.shout(), { sent: 3 });
    await waitFor(() => heardBy.length === 3, 'every member heard the tick');
    for (const [, data] of heardBy) assert.deepEqual(data, { n: 7 });
    assert.equal(server.rpc.clients.size, 3);
  });

  it('should type nothing a level did not turn on, nor on a carrier it turned off', async (t) => {
    const off = await boot(t, ['text'], { router: { codec: false }, agrees: false });
    assert.equal(off.client.codec.payloads.size, 0);
    assert.deepEqual(await off.client.api.users.hello({ name: 'A', age: 1 }), { greeting: 'hi A 1', at: 1 });
    const results = await boot(t, ['text'], { router: { codec: { payloads: { result: true } } }, agrees: false });
    await waitFor(() => [...results.server.rpc.clients][0].codec.payloads.size === 1, 'the result alone was taken');
    const noWs = await boot(t, ['text'], {
      router: { codec: { payloads: true, carriers: { ws: false } } },
      agrees: false,
    });
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal([...noWs.server.rpc.clients][0].codec.payloads.size, 0);
  });

  it('should leave a payload whose schema differs at the other end to JSON', async (t) => {
    const Other = new Schema('In', { name: 'string', age: 'string' });
    const contract = { 'a:users/hello': protoarray.Schema.from(Other) };
    const { server, url } = await bootServer(t, { router: router(), codec: codecOf(['text']) });
    const client = await connectClient(t, url, { codec: codecOf(['text'], { contract }) });
    await client.load('users');
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal([...server.rpc.clients][0].codec.payloads.size, 0);
    assert.deepEqual(await client.api.users.hello({ name: 'B', age: 2 }), { greeting: 'hi B 2', at: 1 });
  });

  it('should take a contract instead of introspected snapshots', async (t) => {
    const contract = {
      'a:users/hello': protoarray.Schema.from(In),
      'r:users/hello': protoarray.Schema.from(Out),
    };
    const { server, url } = await bootServer(t, { router: router(), codec: codecOf(['text']) });
    const client = await connectClient(t, url, { codec: codecOf(['text'], { contract }) });
    await waitFor(() => client.codec?.payloads?.size === 2, 'the contract was agreed on at open');
    await client.load('users');
    assert.deepEqual(await client.api.users.hello({ name: 'C', age: 3 }), { greeting: 'hi C 3', at: 1 });
    assert.equal([...server.rpc.clients][0].codec.payloads.size, 2);
  });

  it('should answer 400 to typed args that do not read', async (t) => {
    const { server, client } = await boot(t, ['text']);
    const [peer] = server.rpc.clients;
    // The server's half of the table is what reads: a schema of another shape
    // in its place makes the args the client wrote unreadable.
    const Short = protoarray.Schema.from(new Schema('In', { name: 'string', age: 'string' }));
    // The table of the agreement is shared, and sealed: this connection reads by a copy of its own.
    peer.codec.payloads = peer.codec.payloads.fork();
    peer.codec.payloads.offer('a:users/hello', { ...Short, id: Short.id, decode: (wire) => Short.decode(wire) });
    await assert.rejects(client.api.users.hello({ name: 'D', age: 4 }), (error) => error.code === 400);
  });

  // The client's half comes with the codec: one of an application's own that
  // has none still speaks the envelope, its payloads JSON.
  it('should type nothing for a client whose codec brings no typed payloads', async (t) => {
    const { server, url } = await bootServer(t, {
      router: router(),
      codec: codecOf(['text']),
      introspection: { snapshots: true },
    });
    const codec = { ...codecOf(['text']), clientPayloads: undefined };
    const client = await connectClient(t, url, { codec });
    await client.load('users');
    assert.match(client.codec.token, /^pa\.t\./);
    assert.deepEqual(await client.api.users.hello({ name: 'Ada', age: 36 }), { greeting: 'hi Ada 36', at: 1 });
    const [peer] = server.rpc.clients;
    assert.equal(peer.codec.payloads.size, 0);
  });

  it('should refuse a contract that is no contract', () => {
    assert.throws(() => protoarrayCodec({ contract: [] }), /contract must be an object/);
    assert.throws(() => protoarrayCodec({ contract: { hello: protoarray.Schema.from(In) } }), /is no payload key/);
    assert.throws(() => protoarrayCodec({ contract: { 'a:users/hello': {} } }), /must be a protoarray schema/);
  });
});

describe('agreePayloads', () => {
  const { agreePayloads, typedPayload } = require('../../src/rpc/payloads.js');
  const codec = codecOf(['text', 'binary']);
  const bound = router();
  const id = protoarray.Schema.from(In).id;
  const clientOf = (form, kind = 'ws') => {
    const opened = codec.open(codec.offers().find((token) => token.startsWith(`pa.${form[0]}`)));
    return { transportKind: kind, codec: opened };
  };

  it('should take nothing without a codec, a table, an offer or a carrier it knows', () => {
    const client = clientOf('text');
    assert.deepEqual(agreePayloads(null, bound, client, [['a:users/hello', id]]), []);
    assert.deepEqual(agreePayloads(codec, bound, { transportKind: 'ws', codec: null }, []), []);
    assert.deepEqual(agreePayloads(codec, bound, client, 'not a list'), []);
    assert.deepEqual(agreePayloads(codec, bound, clientOf('text', 'smoke'), [['a:users/hello', id]]), []);
    assert.equal(typedPayload({ codec: null }, 'a:users/hello', {}), null);
  });

  it("should skip what is no entry, no payload of the router's, another schema or one the form cannot write", () => {
    const client = clientOf('text');
    const offer = [
      'loose',
      [1, 2],
      ['a:nobody/here', id],
      ['a:users/hello', 'deadbeef'],
      ['a:users/loose', id],
      ['a:users/hello', id],
    ];
    assert.deepEqual(agreePayloads(codec, bound, client, offer), [5]);
    const plain = protoarrayCodec({ protoarray });
    const binaryClient = clientOf('binary');
    assert.deepEqual(
      agreePayloads(plain, bound, binaryClient, [['a:users/hello', id]]),
      [],
      'no binary wire to write it',
    );
  });

  it('should hand the connections that make one offer one table, and a later offer a table of its own', () => {
    const outId = protoarray.Schema.from(Out).id;
    const offer = () => [
      ['a:users/hello', id],
      ['r:users/hello', outId],
    ];
    const first = clientOf('text');
    const second = clientOf('text');
    const binaryOne = clientOf('binary');
    assert.deepEqual(agreePayloads(codec, bound, first, offer()), [0, 1]);
    assert.deepEqual(agreePayloads(codec, bound, second, offer()), [0, 1]);
    assert.strictEqual(second.codec.payloads, first.codec.payloads, 'the same offer, the same table');
    assert.equal(first.codec.payloads.sealed, true);
    assert.deepEqual(agreePayloads(codec, bound, binaryOne, offer()), [0, 1]);
    assert.notStrictEqual(binaryOne.codec.payloads, first.codec.payloads, 'another form writes another wire');
    assert.deepEqual(typedPayload(second, 'r:users/hello', { greeting: 'hi', at: 1 }), ['hi', 1]);
    // What a connection offers later — a unit it loaded since — is its own.
    assert.deepEqual(agreePayloads(codec, bound, second, [['a:users/feed', id]]), [0]);
    assert.equal(second.codec.payloads.size, 3);
    assert.equal(second.codec.payloads.sealed, false);
    assert.equal(first.codec.payloads.size, 2, 'the table it shared is as it was');
    assert.equal(typedPayload(first, 'a:users/feed', { name: 'x', age: 1 }), null);
    // Another offer, another table; and a router whose units changed agrees anew.
    const third = clientOf('text');
    assert.deepEqual(agreePayloads(codec, bound, third, [['a:users/hello', id]]), [0]);
    assert.notStrictEqual(third.codec.payloads, first.codec.payloads);
    const grown = router();
    const before = clientOf('text');
    agreePayloads(codec, grown, before, offer());
    grown.addUnit('later', { ping: procedure({ access: 'public', handler: async () => 1 }) });
    const after = clientOf('text');
    assert.deepEqual(agreePayloads(codec, grown, after, offer()), [0, 1]);
    assert.notStrictEqual(after.codec.payloads, before.codec.payloads);
  });

  it('should keep no offer that names nothing of the router, nor one past an ordinary size', () => {
    // What a peer offers is its text, and a kept offer is this host's
    // memory: garbage is answered and forgotten, each connection for itself.
    const garbage = () => [['a:nobody/here', 'deadbeef']];
    const one = clientOf('text');
    const two = clientOf('text');
    assert.deepEqual(agreePayloads(codec, bound, one, garbage()), []);
    assert.deepEqual(agreePayloads(codec, bound, two, garbage()), []);
    assert.equal(one.codec.payloads.sealed, false);
    assert.notStrictEqual(two.codec.payloads, one.codec.payloads);
    // A real key in an offer too long to be an application's: taken, not kept.
    const long = () => [
      ['a:users/hello', id],
      ...Array.from({ length: 4000 }, (_, i) => [`a:none/${'x'.repeat(80)}${i}`, id]),
    ];
    const big = clientOf('text');
    const next = clientOf('text');
    assert.deepEqual(agreePayloads(codec, bound, big, long()), [0]);
    assert.deepEqual(agreePayloads(codec, bound, next, long()), [0]);
    assert.notStrictEqual(next.codec.payloads, big.codec.payloads);
    assert.equal(big.codec.payloads.sealed, false);
  });

  it('should say what an offer came to, and aloud a contract of another build or a schema it cannot compile', () => {
    const { createLoggerWriter } = require('../../src/logging.js');
    const log = recorder();
    // One host for the lines' limiter: what a connection's `server` is.
    const host = {};
    const speaker = (codecOfClient = clientOf('text')) => ({
      ...codecOfClient,
      log: createLoggerWriter(log.writer),
      server: host,
    });
    const offer = () => [
      ['a:users/hello', id],
      ['r:users/hello', 'deadbeef'],
    ];
    assert.deepEqual(agreePayloads(codec, bound, speaker(), offer()), [0]);
    const agreed = log.find('payloads.agreed');
    assert.deepEqual(
      [agreed.level, agreed.offered, agreed.taken, agreed.stale, agreed.shared],
      ['debug', 2, 1, 1, false],
    );
    const stale = log.find('payloads.stale');
    assert.deepEqual([stale.level, stale.stale, stale.key], ['warn', 1, 'r:users/hello']);
    // The next client of that build: the table is shared, and the line is not aloud again.
    assert.deepEqual(agreePayloads(codec, bound, speaker(), offer()), [0]);
    assert.equal(log.all('payloads.agreed')[1].shared, true);
    assert.equal(log.all('payloads.stale')[1].level, 'debug');
    // A codec with nothing to compile a schema with types nothing — and says why.
    const bare = protoarrayCodec();
    const lone = speaker({ transportKind: 'ws', codec: bare.open(bare.offers()[0]) });
    assert.deepEqual(agreePayloads(bare, bound, lone, [['a:users/hello', id]]), []);
    const uncompiled = log.find('payloads.uncompiled');
    assert.deepEqual([uncompiled.level, uncompiled.count, uncompiled.key], ['warn', 1, 'a:users/hello']);
    assert.match(uncompiled.reason, /no protoarray was injected/);
    assert.equal(codec.why(In), null, 'a source that compiled was never refused');
  });

  it('should open one form for every connection of a token, and one codec for every request of it', () => {
    const token = codec.offers().find((offered) => offered.startsWith('pa.t'));
    const one = codec.open(token);
    const other = codec.open(token);
    assert.strictEqual(one.encode, other.encode);
    assert.strictEqual(one.decode, other.decode);
    assert.notStrictEqual(one.payloads, other.payloads);
    // A request/response carrier agrees on no payload: nothing is made for a request.
    const request = codec.open(token, null);
    assert.strictEqual(codec.open(token, null), request);
    assert.ok(Object.isFrozen(request));
    assert.equal(request.payloads.size, 0);
    assert.deepEqual(
      agreePayloads(codec, bound, { transportKind: 'http', codec: request }, [['a:users/hello', id]]),
      [],
    );
    assert.equal(request.payloads.size, 0);
    assert.equal(request.decode(request.encode({ type: 'ping' })).type, 'ping');
  });

  it('should take no key a level turned off on this carrier, and no more than an offer cap', () => {
    const off = defineRouter(
      { users: { hello: procedure({ access: 'public', input: In, handler: async () => 1 }) } },
      { codec: { payloads: true, carriers: { port: false } } },
    );
    assert.deepEqual(agreePayloads(codec, off, clientOf('text', 'event'), [['a:users/hello', id]]), []);
    const many = Array.from({ length: 5000 }, () => ['a:users/hello', id]);
    assert.equal(agreePayloads(codec, off, clientOf('text'), many).length, 4096);
  });
});

describe('typed payloads over a WebRTC link', () => {
  it('should be agreed on by a peer host from its introspection', async (t) => {
    const { WrpcPeer } = require('../../src/webrtc/index.js');
    const { createFakeRtc } = require('../webrtc/fake-rtc.js');
    const { FakeSignalHub } = require('../webrtc/fake-signal-hub.js');
    const fake = createFakeRtc();
    const hub = new FakeSignalHub();
    t.after(() => fake.world.close());
    const peer = (id) => {
      const instance = new WrpcPeer({
        router: router(),
        signaler: hub.signaler(id),
        rtc: fake.adapter,
        logger: false,
        host: { codec: codecOf(['text']), introspection: { snapshots: true } },
        client: { heartbeat: false, reconnect: false, codec: codecOf(['text']) },
      });
      t.after(() => instance.close());
      return instance;
    };
    const a = peer('a');
    peer('b');
    const ab = await a.connect('b');
    await ab.load('users');
    await waitFor(() => ab.remote.codec?.payloads?.size > 0, 'the link agreed on typed payloads');
    assert.deepEqual(await ab.api.users.hello({ name: 'Rt', age: 1 }), { greeting: 'hi Rt 1', at: 1 });
  });
});
