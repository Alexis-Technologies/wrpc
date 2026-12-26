'use strict';

const { randomBytes, timingSafeEqual } = require('node:crypto');
const { ServerTransport } = require('../transport.js');
const { resolveGenerateId } = require('../utils.js');
const { createLoggerWriter } = require('../logging.js');
const { UNKNOWN_TARGET } = require('../rpc/dispatcher.js');
const { normalizeCompression, chooseEncoding, markEncoded, encodedWriter } = require('../content-encoding.js');
const { createFailureReporter } = require('../compression/sync.js');
const { ArgumentError } = require('../errors.js');

// Server-Sent Events as a wrpc transport.
//
// SSE is one-way, so a channel is two halves that find each other by id:
//   GET  {basePath}/events?channel=<id>.<secret>   the server -> client stream
//   POST {basePath} + x-wrpc-channel: <id>.<secret>   the client -> server direction
// Both halves belong to ONE server-side Client, which is what lets a
// subscription started by a POST deliver its values down the GET stream.
// The POST answers 202 with no body; every reply — callbacks included —
// comes back on the stream, exactly like the Service Worker port transport.
//
// The id IDENTIFIES the channel and comes from the application's
// generator (a uuid, a cuid, a counter — the format is its business, and
// one `generateId` covers every id the server mints). What AUTHORIZES a
// request to act on the channel is the secret: 18 random bytes the server
// draws per channel and hands out with the id in the `ready` frame, which
// every re-attach and POST must present again (constants.js has the wire
// form). A channel opened without a cookie or a bearer used to be held by
// its id alone — a guessable generator was a hijack.
//
// Serverless-friendly by construction: no upgrade, no long-lived socket
// beyond the response body, and nothing but HTTP in either direction.
//
// What it cannot do is binary: SSE frames are text, so wrpc's binary streams
// are refused on this transport rather than silently corrupted.

const { CHANNEL_HEADER, joinChannelRef } = require('./constants.js');

const DEFAULT_RETENTION = 30 * 1000;
// The channel secret: 18 bytes is 24 base64url characters, 144 bits — no
// padding, no dot, and beyond guessing at any request rate.
const SECRET_BYTES = 18;
const DEFAULT_REPLAY = 100;
// The replay buffer is per-channel memory held for `retention` even with no
// stream attached — a byte budget caps it where a frame-count cap cannot
// (100 frames of 1 MB each is not "bounded").
const DEFAULT_REPLAY_BYTES = 1024 * 1024;
const DEFAULT_HEARTBEAT = 15 * 1000;
const DEFAULT_RETRY = 2000;
// One GET is one channel held for `retention` even after the response dies,
// so channel creation is memory a peer can buy with plain HTTP requests —
// both caps are generous but present, like maxSubscriptions.
const DEFAULT_MAX_CHANNELS = 10000;
const DEFAULT_MAX_CHANNELS_PER_ADDRESS = 100;

const SSE_HEADERS = {
  'Content-Type': 'text/event-stream',
  'Cache-Control': 'no-cache, no-transform',
  Connection: 'keep-alive',
  // Nginx buffers proxied responses by default, which turns a live stream
  // into one delivered at the end of time.
  'X-Accel-Buffering': 'no',
};

// A JSON packet never contains a raw newline (they are escaped inside
// strings), so one `data:` line always suffices.
const frame = (id, payload) => `id: ${id}\ndata: ${payload}\n\n`;

class ServerSseTransport extends ServerTransport {
  kind = 'sse';

  // Persistent — it carries events and subscriptions — but text-only.
  binary = false;

  #writer = null;
  #closed = false;

  constructor(channelId, remoteAddress = '') {
    super(remoteAddress);
    this.channelId = channelId;
    this.connection = this; // what Client.persistent checks
    // Revision 1, to every client: an event stream carries text, and a 1.0
    // client reads it — with nothing on the GET to tell the two apart. A
    // packet holding bytes travels as the JSON 1.0 made of it, both ways.
    this.revision = 1;
    this.attachments = false;
  }

  get attached() {
    return this.#writer !== null;
  }

  attach(writer) {
    this.#writer = writer;
    // A producer parked on backpressure while this channel was detached
    // writes nothing, so the new response's own 'drain' can never fire —
    // a fresh sink IS the relief, and has to say so.
    this.emit('drain');
  }

  /** True while `writer` is the one currently attached. */
  isCurrent(writer) {
    return this.#writer === writer;
  }

  detach() {
    this.#writer = null;
  }

  /**
   * Writes one SSE event. Returns the sink's backpressure signal so the
   * subscription pump can wait, exactly as it does on a socket.
   */
  writeFrame(text) {
    if (!this.#writer || this.#closed) return false;
    try {
      return this.#writer.write(text) !== false;
    } catch {
      // The response died under us; the close listener will clean up.
      return false;
    }
  }

  write(data) {
    if (typeof data !== 'string') {
      throw new ArgumentError('SSE transport carries text only: binary streams need a WebSocket');
    }
    return this.emitPacket(data);
  }

  // Set by the channel, which owns the id sequence and the replay buffer.
  emitPacket(payload) {
    return this.onPacket ? this.onPacket(payload) : false;
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.emit('close');
  }
}

// One channel: a Client, its transport, the outbound id sequence and the
// replay buffer that makes Last-Event-ID mean something.
//
// `key` is the identity the channel was created under (the session token
// read from the opening GET's cookie, or '' for an anonymous peer). Every
// re-attach and every POST must present the same key: without the check the
// channel id alone is a bearer token for a session-carrying Client, and ids
// travel in URLs, which proxies and logs keep.
class SseChannel {
  constructor({ id, secret = '', key = '', client, transport, replay, replayBytes, retention }) {
    this.id = id;
    // The credential (server-drawn); `key` is the identity the opening GET
    // presented, a second lock for a channel opened with one.
    this.secret = secret;
    this.key = key;
    this.client = client;
    this.transport = transport;
    this.retention = retention;
    this.writer = null;
    // A preallocated ring (slots + head + count), not push/shift: shift on
    // every SSE event cost ~320 ns at the default replay=100 against ~7 ns
    // for the ring — bench/replay-buffer.js; same shape as EventLog and
    // SegmentQueue. Capacity is `replay` (the frame-count budget); the byte
    // budget below can hold the COUNT lower, never higher.
    // oxlint-disable-next-line unicorn/no-new-array
    this.buffer = new Array(replay);
    this.head = 0;
    this.count = 0;
    this.replay = replay;
    this.replayBytes = replayBytes;
    this.bytes = 0;
    this.cursor = 0;
    this.timer = null;
    transport.onPacket = (payload) => this.push(payload);
  }

  // Drops the oldest retained frame and its bytes from the accounting.
  #evict() {
    const dropped = this.buffer[this.head];
    this.buffer[this.head] = undefined;
    this.head = (this.head + 1) % this.replay;
    this.count--;
    this.bytes -= dropped.text.length;
  }

  push(payload) {
    const id = this.cursor++;
    const text = frame(id, payload);
    // Two budgets, both honest: frame count AND bytes. The count budget is
    // the ring's own capacity — a full ring overwrites its oldest slot.
    if (this.count === this.replay) this.#evict();
    this.buffer[(this.head + this.count) % this.replay] = { id, text };
    this.count++;
    this.bytes += text.length;
    while (this.count > 0 && this.replayBytes > 0 && this.bytes > this.replayBytes) this.#evict();
    return this.transport.writeFrame(text);
  }

  /**
   * Replays everything the peer says it did not see — or says so when it
   * CANNOT. Frames the ring buffer already dropped are gone: silently
   * resuming past them used to look like "nothing was missed". The `gap`
   * frame is the client's signal to drop its channel state and start over.
   */
  resume(lastEventId) {
    const cursor = Number(lastEventId);
    if (!Number.isFinite(cursor)) return null;
    const oldest = this.count > 0 ? this.buffer[this.head].id : this.cursor;
    if (cursor < oldest - 1) {
      this.transport.writeFrame(`event: gap\ndata: ${JSON.stringify({ oldest })}\n\n`);
      return 'gap';
    }
    for (let i = 0; i < this.count; i++) {
      const entry = this.buffer[(this.head + i) % this.replay];
      if (entry.id <= cursor) continue;
      this.transport.writeFrame(entry.text);
      // The sink died mid-replay: the rest would go nowhere.
      if (!this.transport.attached) break;
    }
    return 'replay';
  }
}

class SseChannels {
  #channels = new Map();
  #byAddress = new Map(); // remoteAddress -> live channel count
  #options;
  #addClient;
  #channelKey;
  #clientAddress;
  #log;
  #otel;
  #generateId;
  // Told of every channel by its id: `(id, isOpen)`.
  #observe;
  // The normalized `sse.compression` option, or null (off, the default):
  // one gzip member per response, flushed after every event.
  #compression = null;
  // An encoder stream that failed, counted and said once per coding.
  #failed;

  constructor({
    addClient,
    channelKey = null,
    log = globalThis.console,
    otel = null,
    generateId = null,
    compression = null,
    observe = null,
    ...options
  } = {}) {
    this.#observe = observe;
    this.#compression = normalizeCompression(compression, 'SseChannels: options', { streaming: true });
    this.#failed = createFailureReporter(createLoggerWriter(log), otel);
    this.#addClient = addClient;
    // Strict, unlike the 1.0 options: this one is new, so a bad generator
    // is a TypeError here rather than a channel id that fails later.
    // The core passes its own, so one `generateId` on the server covers
    // channel ids too.
    this.#generateId = resolveGenerateId(generateId, 'SseChannels').generate;
    // Extracts the identity a request presents (the session token from its
    // cookie); injected by the core, which owns the SessionManager. Without
    // one every request presents the same identity and only the unguessable
    // id protects the channel.
    this.#channelKey = channelKey ?? (() => '');
    this.#log = createLoggerWriter(log);
    this.#otel = otel;
    // What maxChannelsPerAddress counts by. The default is the TCP peer —
    // which behind a reverse proxy or L7 balancer is ONE address for every
    // real client, so the 101st user through the proxy would be refused 429
    // at 1% of the node's budget. Deployments behind a proxy inject their
    // own reader (X-Forwarded-For's client hop, a CDN header), duck-typed
    // like the codec/logger seams, or set maxChannelsPerAddress: 0.
    this.#clientAddress =
      typeof options.clientAddress === 'function' ? options.clientAddress : (call) => call.remoteAddress ?? '';
    this.#options = {
      retention: options.retention ?? DEFAULT_RETENTION,
      replay: options.replay ?? DEFAULT_REPLAY,
      heartbeat: options.heartbeat ?? DEFAULT_HEARTBEAT,
      retry: options.retry ?? DEFAULT_RETRY,
      replayBytes: options.replayBytes ?? DEFAULT_REPLAY_BYTES,
      maxChannels: options.maxChannels ?? DEFAULT_MAX_CHANNELS,
      maxChannelsPerAddress: options.maxChannelsPerAddress ?? DEFAULT_MAX_CHANNELS_PER_ADDRESS,
    };
  }

  get size() {
    return this.#channels.size;
  }

  get(channelId) {
    return this.#channels.get(channelId) ?? null;
  }

  /**
   * True when `secret` is the channel's — the credential handed out in its
   * `ready` frame. Constant-time, and a missing or wrong one is answered
   * exactly like an unknown channel (409): the id's existence is not told.
   */
  holds(channel, secret) {
    if (typeof secret !== 'string' || secret.length === 0) return false;
    // Lengths compared as BYTES: `timingSafeEqual` throws on a mismatch, and
    // a peer's non-ASCII secret is as long in characters as the real one
    // while longer in bytes.
    const given = Buffer.from(secret);
    const expected = Buffer.from(channel.secret);
    return given.length === expected.length && timingSafeEqual(given, expected);
  }

  /** True when `headers` present the identity the channel was created under (checked after `holds`). */
  authorized(channel, requestHeaders) {
    return channel.key === this.#channelKey(requestHeaders ?? {});
  }

  #refuse(call, headers, code, message) {
    // A refusal that happens before any Client exists produced no log line
    // and no metric anywhere — a 429ing capacity cap was invisible until a
    // user complained. Counted on the same series as answered traffic
    // (UNKNOWN_TARGET keeps cardinality flat).
    this.#log.warn({ event: 'sse.refused', code, reason: message });
    this.#otel?.recordCall(UNKNOWN_TARGET, 'error', code);
    const body = Buffer.from(JSON.stringify({ type: 'callback', id: '', error: { message, code } }));
    call.respond({ status: code, headers: { ...headers, 'Content-Type': 'application/json' }, body });
  }

  /**
   * Opens (or re-attaches) the server -> client half.
   * `call.stream` is the seam every adapter implements; a host that cannot
   * stream gets an honest 501 instead of a response that never arrives.
   *
   * Channel ids are SERVER-minted: a request without one gets a fresh
   * channel and learns the id and the secret from the `ready` frame. A
   * request naming an id re-attaches to that channel — 409 when it is
   * unknown (expired, another instance, a guess) or its `secret` is not the
   * channel's, 403 when the request's cookie does not present the identity
   * the channel was created under.
   *
   * `headers` are RESPONSE headers (CORS and the rest); the REQUEST headers a
   * new channel's client is built from come off `call` itself.
   */
  open(call, { channelId = null, secret = '', lastEventId = null, headers = {}, codec = null } = {}) {
    if (typeof call.stream !== 'function') {
      return void call.respond({
        status: 501,
        headers: { 'Content-Type': 'application/json' },
        body: Buffer.from(
          JSON.stringify({ type: 'callback', id: '', error: { message: 'SSE unsupported', code: 501 } }),
        ),
      });
    }
    const existing = channelId ? this.#channels.get(channelId) : null;
    if (channelId && (!existing || !this.holds(existing, secret))) {
      // Distinguishable from every other refusal: the client reacts to 409
      // by dropping its stale channel state and starting a fresh one. The
      // same answer for a channel that exists but whose secret was not
      // presented: a guessed id learns nothing.
      return void this.#refuse(call, headers, 409, 'Unknown channel');
    }
    if (existing && !this.authorized(existing, call.headers)) {
      return void this.#refuse(call, headers, 403, 'Channel belongs to another session');
    }
    if (!existing) {
      const refusal = this.#capacity(this.#clientAddress(call));
      if (refusal) return void this.#refuse(call, headers, refusal.code, refusal.message);
    }
    const channel = existing ?? this.#create(call, codec);
    if (existing && channel.timer) {
      clearTimeout(channel.timer);
      channel.timer = null;
    }
    // Encoded when the option is on and this GET asked for it: the decision
    // is per response, so a re-attach from a peer that stopped accepting
    // the coding gets a plain stream on the same channel.
    const streamHeaders = { ...headers, ...SSE_HEADERS };
    const compression = this.#compression;
    const encoder = compression === null ? null : chooseEncoding(compression, call, streamHeaders);
    if (encoder !== null) markEncoded(streamHeaders, encoder.token);
    let writer = call.stream({ status: 200, headers: streamHeaders });
    if (!writer) {
      // The host could not open the stream. A channel created for it would
      // sit there with no writer, no retention timer and no close listener —
      // unreachable and never collected.
      if (!existing) channel.transport.close();
      return;
    }
    if (encoder !== null) {
      writer = encodedWriter(writer, encoder, (error) => this.#failed('sse', 'encode', encoder.token, error));
    }
    // Replacing a live writer: the superseded response is nobody's now, so
    // end it rather than leaking it open until a proxy times it out.
    const previous = channel.writer;
    channel.writer = writer;
    if (previous && previous !== writer) {
      try {
        previous.end();
      } catch (error) {
        this.#log.error({ err: error, event: 'sse.supersede', channel: channel.id });
      }
    }
    channel.transport.attach(writer);
    // The response's own high-water mark is the channel's backpressure, so
    // the subscription pump waits on it exactly as it does on a socket.
    writer.onDrain?.(() => channel.transport.emit('drain'));
    // The client needs its channel reference before it can POST anything,
    // and this frame is the ONLY place the server hands it out (again on a
    // re-attach: the frame's shape is one, and the client that re-attached
    // already holds it). ONE opaque string — `<id>.<secret>` — in the field
    // 1.0 named `channel`: a 1.0 client presents whatever it was given
    // there, so it presents the secret without knowing there is one, and
    // the credential costs no revision of the protocol.
    writer.write(`retry: ${this.#options.retry}\n\n`);
    const ref = joinChannelRef(channel.id, channel.secret);
    // The codec a new channel was opened with (protocol.md#packet-codecs):
    // named on every ready frame, a re-attach's included — it is the channel's.
    const token = channel.transport.codec?.negotiated === true ? channel.transport.codec.token : null;
    const ready = token === null ? { channel: ref } : { channel: ref, codec: token };
    writer.write(`event: ready\ndata: ${JSON.stringify(ready)}\n\n`);
    this.#otel?.recordSseEvent(existing ? 'reattach' : 'open');
    if (existing && lastEventId !== null) {
      const outcome = channel.resume(lastEventId);
      // A gap is REAL event loss: the peer is being told to start over,
      // and until this line nothing on either side said so.
      if (outcome === 'gap') {
        this.#log.warn({ event: 'sse.gap', channel: channel.id, requested: lastEventId });
      }
      if (outcome) this.#otel?.recordSseEvent(outcome);
    }
    this.#beat(channel, writer);
    writer.onClose?.(() => this.#detach(channel, writer));
    return channel;
  }

  #capacity(address) {
    const { maxChannels, maxChannelsPerAddress } = this.#options;
    if (maxChannels > 0 && this.#channels.size >= maxChannels) {
      return { code: 503, message: 'Too many channels' };
    }
    const held = this.#byAddress.get(address) ?? 0;
    if (maxChannelsPerAddress > 0 && held >= maxChannelsPerAddress) {
      return { code: 429, message: 'Too many channels from this address' };
    }
    return null;
  }

  // The GET that opens a channel is the channel's only handshake, so its
  // headers are handed on: they carry the cookie the client's session is
  // restored from, exactly as an upgrade's headers do for a socket. The id
  // is minted here — never taken from the request — and the secret drawn
  // here; holding the secret is what proves a later request is the
  // channel's, and the cookie's token is captured as the key it must
  // present again on top.
  #create(call, codec = null) {
    const channelId = this.#generateId();
    const secret = randomBytes(SECRET_BYTES).toString('base64url');
    // The capacity key comes from the seam; the transport keeps the raw
    // TCP peer, which is what client.meta reports.
    const address = this.#clientAddress(call);
    const transport = new ServerSseTransport(channelId, call.remoteAddress ?? '');
    // Set before the client exists: an onConnect hook may already send.
    if (codec !== null) transport.codec = codec;
    // The whole call, not just its headers: the injected addClient builds
    // the client's meta (headers, url, remoteAddress) from it too.
    const client = this.#addClient(transport, call);
    const key = this.#channelKey(call.headers ?? {});
    const channel = new SseChannel({ id: channelId, secret, key, client, transport, ...this.#options });
    this.#channels.set(channelId, channel);
    this.#observe?.(channelId, true);
    this.#byAddress.set(address, (this.#byAddress.get(address) ?? 0) + 1);
    // Every teardown path — retention timeout, close(), a dead response —
    // ends at transport.close(), which is idempotent, so this is the one
    // place the gauge can come back down exactly once.
    this.#otel?.recordSseChannel(1);
    transport.once('close', () => {
      this.#channels.delete(channelId);
      this.#observe?.(channelId, false);
      const held = this.#byAddress.get(address) ?? 0;
      if (held <= 1) this.#byAddress.delete(address);
      else this.#byAddress.set(address, held - 1);
      this.#otel?.recordSseChannel(-1);
      if (channel.timer) clearTimeout(channel.timer);
      // End the response too, whoever closed the client: a stream left open
      // tells its client nothing, and holds the socket — a host waiting on
      // `server.close()` would wait forever.
      const { writer } = channel;
      channel.writer = null;
      transport.detach();
      try {
        writer?.end();
      } catch (error) {
        this.#log.error({ err: error, event: 'sse.close', channel: channelId });
      }
    });
    return channel;
  }

  // Comment frames keep proxies (and some mobile networks) from deciding an
  // idle response is a dead one.
  #beat(channel, writer) {
    if (!(this.#options.heartbeat > 0)) return;
    const timer = setInterval(() => {
      // Scoped to this writer: a superseded stream's heartbeat must not keep
      // writing into the one that replaced it.
      if (channel.transport.isCurrent(writer)) return void channel.transport.writeFrame(': ping\n\n');
      clearInterval(timer);
    }, this.#options.heartbeat);
    timer.unref?.();
    writer.onClose?.(() => clearInterval(timer));
  }

  // A dropped stream is usually a network blip, not a goodbye: the channel
  // (and everything it is subscribed to) is held for `retention` so a
  // reconnect can re-attach and replay instead of starting over.
  #detach(channel, writer) {
    // Scoped to the writer that actually closed. A response replaced by a
    // reconnect closes LATER than the one that replaced it, and detaching on
    // that would tear down a perfectly live stream.
    if (!channel.transport.isCurrent(writer)) return;
    channel.transport.detach();
    channel.writer = null;
    if (channel.timer) clearTimeout(channel.timer);
    channel.timer = setTimeout(() => {
      this.#channels.delete(channel.id);
      this.#log.debug({ event: 'sse.expired', channel: channel.id });
      this.#otel?.recordSseEvent('expired');
      channel.transport.close();
    }, channel.retention);
    channel.timer.unref?.();
  }

  /** Ends every channel; used when the server itself closes. */
  close() {
    for (const channel of Array.from(this.#channels.values())) {
      this.#channels.delete(channel.id);
      try {
        channel.transport.close();
      } catch (error) {
        this.#log.error({ err: error, event: 'sse.close', channel: channel.id });
      }
    }
  }
}

module.exports = {
  CHANNEL_HEADER,
  DEFAULT_RETENTION,
  DEFAULT_REPLAY,
  SSE_HEADERS,
  ServerSseTransport,
  SseChannel,
  SseChannels,
};
