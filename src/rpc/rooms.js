'use strict';

const { jsonParse, backoffDelay } = require('../utils.js');
const { createLoggerWriter } = require('../logging.js');
const { hasBytes, encodeAttachments } = require('../attachments.js');
const { packetText, reshaped, serializedData } = require('./server-transport.js');
const { types, typedData } = require('./payloads.js');
const { lineLevels } = require('./errors.js');
const { ConfigError, ArgumentError } = require('../errors.js');

// Rooms: named groups of clients, layered on top of the existing
// `{ type: 'event' }` packets — no new wire type is needed, a room broadcast
// is just the same event packet sent to several connections.
//
// The registry is the single source of truth for both directions (which
// clients a room holds, which rooms a client joined) so a disconnect only has
// to call leaveAll(client): Client itself keeps no room state that could drift.
//
// Cross-instance fan-out is optional and lives behind the backplane contract
// (see src/scaling/): RoomsBackplane publishes every non-local emit and
// replays what other instances published. Delivery is at-most-once — see
// docs/reference/protocol.md.

const BROADCAST_CHANNEL = 'broadcast';
const ROOM_CHANNEL_PREFIX = 'room:';
const ENVELOPE_VERSION = 1;

// How long a broadcast question waits for each client's answer. Matches the
// client's default call timeout: an ask is a call in the other direction.
const DEFAULT_ASK_TIMEOUT = 7_000;
const EMPTY_ASK = { answers: [], errors: [], expected: 0, incomplete: false };

const EMPTY = new Set();

// Binds a room registry to an injected backplane.
//
// Channel scheme (the socket.io Redis-adapter shape): a broadcast, or an emit
// targeting more than one room, goes to the single `broadcast` channel every
// instance subscribes to; a single-room emit goes to that room's own channel,
// which only instances holding members of it subscribe to. Either way an
// envelope reaches a given instance through exactly ONE channel, so no
// receiver-side deduplication is needed.
// How long an emptied room's channel stays subscribed (ms): the grace
// window that absorbs reconnect churn. 0 disables (`rooms: { linger: 0 }`).
const DEFAULT_LINGER = 5_000;
// Channels whose publish counters are kept per generation (see #seq).
const DEFAULT_MAX_TRACKED = 16384;
// The publishers a channel remembers the sequence of: one per instance that
// ever published to it, so a long-lived room met a new one with every
// deploy and forgot none. Past this many the oldest is let go — a publisher
// it meets again starts over, its first gap unseen.
const MAX_PEERS = 1024;

const roomChannel = (room) => ROOM_CHANNEL_PREFIX + room;

const checkRoom = (room) => {
  if (typeof room !== 'string' || room.length === 0) {
    throw new ArgumentError('Room name must be a non-empty string');
  }
  return room;
};

class RoomRegistry {
  #rooms = new Map(); // room -> Set<Client>
  #joined = new Map(); // Client -> Set<room>
  #onSubscribe;
  #onUnsubscribe;
  #onJoin;
  #onLeave;

  // onSubscribe/onUnsubscribe fire when a room gains its first member and
  // loses its last one: that is exactly when a backplane has to (un)subscribe
  // the room's channel. onJoin/onLeave fire on EVERY membership change: the
  // cluster's presence deltas. Plain callbacks rather than events: a
  // membership change happens per join and per leave of every client, and
  // Emitter.emit answers a promise for each call (bench/emitter.js has what
  // an emit costs; a callback is a call).
  constructor({ onSubscribe = null, onUnsubscribe = null, onJoin = null, onLeave = null } = {}) {
    this.#onSubscribe = onSubscribe;
    this.#onUnsubscribe = onUnsubscribe;
    this.#onJoin = onJoin;
    this.#onLeave = onLeave;
  }

  get size() {
    return this.#rooms.size;
  }

  list() {
    return Array.from(this.#rooms.keys());
  }

  members(room) {
    return this.#rooms.get(room) ?? EMPTY;
  }

  count(room) {
    return this.#rooms.get(room)?.size ?? 0;
  }

  has(room) {
    return this.#rooms.has(room);
  }

  roomsOf(client) {
    return this.#joined.get(client) ?? EMPTY;
  }

  join(client, room) {
    checkRoom(room);
    // A handler that wakes after the disconnect — through `client.join` or
    // `server.rooms.join` — joins nothing: the client's leaveAll ran, and it
    // stayed a member for the life of the process.
    if (client.gone === true) return false;
    let members = this.#rooms.get(room);
    const created = !members;
    if (created) {
      members = new Set();
      this.#rooms.set(room, members);
    }
    if (members.has(client)) return false;
    members.add(client);
    let rooms = this.#joined.get(client);
    if (!rooms) {
      rooms = new Set();
      this.#joined.set(client, rooms);
    }
    rooms.add(room);
    if (created && this.#onSubscribe) this.#onSubscribe(room);
    if (this.#onJoin) this.#onJoin(room, client);
    return true;
  }

  leave(client, room) {
    const members = this.#rooms.get(room);
    if (!members || !members.delete(client)) return false;
    const rooms = this.#joined.get(client);
    if (rooms) {
      rooms.delete(room);
      if (rooms.size === 0) this.#joined.delete(client);
    }
    if (this.#onLeave) this.#onLeave(room, client);
    if (members.size > 0) return true;
    this.#rooms.delete(room);
    if (this.#onUnsubscribe) this.#onUnsubscribe(room);
    return true;
  }

  leaveAll(client) {
    const rooms = this.#joined.get(client);
    if (!rooms) return;
    // Copy: leave() mutates the very set being iterated.
    const list = Array.from(rooms);
    for (let i = 0; i < list.length; i++) this.leave(client, list[i]);
    this.#joined.delete(client);
  }

  clear() {
    const rooms = this.list();
    this.#rooms.clear();
    this.#joined.clear();
    if (!this.#onUnsubscribe) return;
    for (let i = 0; i < rooms.length; i++) this.#onUnsubscribe(rooms[i]);
  }
}

// An immutable, chainable delivery target. Every modifier returns a NEW
// Broadcast, so `const room = server.to('chat')` can be kept and reused
// without later `.except()` calls leaking into it.
// The message one emit already built for a codec's token and a member's
// flags, in its `[token, flags, message, …]` — or null.
const codedFor = (coded, token, flags) => {
  for (let i = 0; i < coded.length; i += 3) {
    if (coded[i] === token && coded[i + 1] === flags) return coded[i + 2];
  }
  return null;
};

class Broadcast {
  #registry;
  #clients;
  #publish;
  #cluster;
  #targets;
  #excluded;
  #localOnly;
  #log;
  #otel;
  #codec;
  #attachments;
  // The host's lookup of an outbound event's serializer by its name
  // (Router#eventSerializer), or null where nothing serializes events.
  #serializer;

  constructor({
    registry,
    clients,
    publish = null,
    cluster = null,
    log = globalThis.console,
    otel = null,
    codec = null,
    attachments = true,
    targets = null,
    excluded = null,
    localOnly = false,
    serializer = null,
  }) {
    this.#registry = registry;
    this.#clients = clients;
    this.#publish = publish;
    this.#cluster = cluster;
    this.#log = createLoggerWriter(log);
    this.#otel = otel;
    this.#codec = codec;
    this.#attachments = attachments;
    this.#targets = targets;
    this.#excluded = excluded;
    this.#localOnly = localOnly;
    this.#serializer = serializer;
  }

  // What packetText reads of a carrier — this fan-out's codec and its
  // attachments flag — and the event's data through its serializer.
  #eventData(name, data) {
    const serialize = this.#serializer === null ? null : this.#serializer(name);
    return serialize === null ? null : serializedData(this.#carrier(), serialize, data, 'An event');
  }

  #carrier() {
    return { codec: this.#codec, attachments: this.#attachments };
  }

  #derive(changes) {
    return new Broadcast({
      registry: this.#registry,
      clients: this.#clients,
      publish: this.#publish,
      cluster: this.#cluster,
      log: this.#log,
      otel: this.#otel,
      codec: this.#codec,
      attachments: this.#attachments,
      targets: this.#targets,
      excluded: this.#excluded,
      localOnly: this.#localOnly,
      serializer: this.#serializer,
      ...changes,
    });
  }

  // Narrowing to rooms is a union, not an intersection: to('a').to('b')
  // reaches everyone in either room, each client exactly once.
  //
  // to() with no rooms narrows to NOBODY, not to everybody. `to(...list)`
  // with an empty list is the dangerous case — the reading where it falls
  // back to every connected client is the `WHERE id IN ()` mistake.
  to(...rooms) {
    for (let i = 0; i < rooms.length; i++) checkRoom(rooms[i]);
    const targets = this.#targets ? [...this.#targets, ...rooms] : [...rooms];
    return this.#derive({ targets });
  }

  except(...clients) {
    if (clients.length === 0) return this;
    const excluded = new Set(this.#excluded);
    for (let i = 0; i < clients.length; i++) excluded.add(clients[i]);
    return this.#derive({ excluded });
  }

  // Suppresses the backplane publish: the event stays on this instance.
  // Also how replayed remote events are delivered, so they are not echoed
  // back onto the backplane.
  local() {
    return this.#derive({ localOnly: true });
  }

  get rooms() {
    return this.#targets ? [...this.#targets] : null;
  }

  #recipients() {
    if (!this.#targets) return this.#clients();
    if (this.#targets.length === 1) return this.#registry.members(this.#targets[0]);
    const recipients = new Set();
    for (let i = 0; i < this.#targets.length; i++) {
      for (const client of this.#registry.members(this.#targets[i])) recipients.add(client);
    }
    return recipients;
  }

  /**
   * Sends `{ type: 'event', name, data }` to every matching client and
   * returns how many received it LOCALLY — remote instances are reached
   * through the backplane, whose delivery this number says nothing about.
   */
  /**
   * `unreliable: true` sends to every recipient whose transport has
   * datagrams as one (lossy, unordered), and reliably to the rest — and
   * carries the flag across the backplane, so remote instances do the same.
   */
  emit(name, data, options = null) {
    if (typeof name !== 'string' || name.length === 0) {
      throw new ArgumentError('Event name must be a non-empty string');
    }
    const unreliable = options?.unreliable === true;
    // Narrowed to no rooms at all: nobody here, nobody anywhere — so there
    // is nothing to publish either.
    if (this.#targets && this.#targets.length === 0) return 0;
    // Serialized ONCE for the whole fan-out: a room of N used to pay
    // JSON.stringify (and utf8 encoding downstream) N times for one emit.
    // A payload that cannot serialize (circular) is reported, not thrown:
    // the broadcaster is usually far from whoever built the value.
    let text = null;
    let binary = false;
    let serialized = null;
    const packet = { type: 'event', name, data };
    try {
      // The event's serializer (its `emits` entry's `schema.data`), once
      // for the whole fan-out: the projection travels to every recipient,
      // and across the backplane the data goes as it is — each instance
      // serializes for its own.
      serialized = this.#eventData(name, data);
      // A configured codec is server-wide, so this stays a SINGLE encode
      // for the whole fan-out — same property the JSON path has. Bytes in
      // the data make it ONE attachments frame for every recipient that
      // reads frames.
      if (serialized !== null) text = packetText(this.#carrier(), packet, serialized);
      else if (this.#codec) text = this.#codec.encode(packet);
      else if (this.#attachments !== false && hasBytes(packet)) {
        binary = true;
        text = encodeAttachments(packet);
      } else text = JSON.stringify(packet);
    } catch (error) {
      this.#log.error({ err: error, event: 'broadcast.serialize', name });
      return 0;
    }
    // ONE shared message for the whole fan-out. `frames` is a slot the
    // recipient's engine fills with the encoded (and, per negotiated
    // window, deflated) frame on first use and every later recipient
    // reuses — so the wire bytes, like the JSON, are built once per emit,
    // not once per member. Engines without the seam read `text`. `inner`
    // is the same idea for a SEALED recipient, which shares no wire bytes:
    // the plaintext it seals, built once (src/encryption/server.js). Both
    // slots exist from the start so the object keeps one shape.
    const message = { text, frames: null, inner: null, compress: options === null || options.compress !== false };
    // The same event for a recipient that reads no frames — a 1.0 client on
    // a revision-1 connection (protocol.md#versioning): the JSON 1.0 sent,
    // built on the first such recipient and shared by the rest, so a mixed
    // room costs one extra stringify per emit, not one per member
    // (bench/broadcast-revisions.js).
    let plain = null;
    // The same event in each negotiated codec's form, built on the first
    // recipient that speaks it (protocol.md#packet-codecs): one encode per
    // form, however many members speak it. `[token, flags, message, …]` — a
    // handful of forms at most, found by comparing: a key written for every
    // member (two template strings and a Map) cost a member of a codec room
    // 270 ns where a JSON member costs 50 (bench/broadcast-revisions.js).
    let coded = null;
    let eventKey = null;
    let sent = 0;
    for (const client of this.#recipients()) {
      if (this.#excluded?.has(client)) continue;
      // HTTP clients cannot carry events; skipping beats throwing mid-fan-out.
      if (!client.persistent) continue;
      try {
        let shared = message;
        const { codec } = client;
        if (codec?.negotiated === true) {
          coded ??= [];
          eventKey ??= `e:${name}`;
          // Typed where the member's connection agreed on the event's
          // schema: one more form, the same across every such member.
          const table = codec.payloads;
          const agreed = table !== undefined && table !== null && table.size > 0 && table.has(eventKey);
          const flags = (client.attachments ? 2 : 0) + (agreed ? 1 : 0);
          const { token } = codec;
          shared = codedFor(coded, token, flags);
          if (shared === null) {
            // Data that does not fit the schema comes back null, and this
            // form's members get the event untyped — written once for all
            // of them, like any other form.
            const typed = agreed ? typedData(client, eventKey, data) : null;
            const own = codec.encode(packet, typed ?? serialized, typed === null && client.attachments);
            shared = { text: own, frames: null, inner: null, compress: message.compress };
            coded.push(token, flags, shared);
          }
        } else if (binary && !client.attachments) {
          // Its own slots: `message.frames` may already hold the frame an
          // earlier recipient's engine built from the binary form.
          if (plain === null) {
            plain = { text: JSON.stringify(packet), frames: null, inner: null, compress: message.compress };
          }
          shared = plain;
        }
        const flushed = client.sendShared(shared, unreliable ? options : null);
        sent++;
        // Not silently discarded any more: a recipient above its high-water
        // mark is visible in the metrics, and every persistent carrier's
        // maxBackpressure cap — the WebSocket engine's, the WebTransport
        // socket's, a data channel's — is what disconnects one that never
        // drains.
        if (flushed === false) this.#otel?.recordBackpressure(client.transportKind);
      } catch (error) {
        // One dead socket must not truncate the fan-out.
        this.#log.error({ err: error, event: 'broadcast.send', name });
      }
    }
    const published = Boolean(!this.#localOnly && this.#publish);
    if (published) {
      // The flags ride only when set: the envelope stays what it was. An
      // event whose data holds bytes crosses as a binary envelope — JSON has
      // no bytes, and they would arrive as the plain objects the
      // attachments frame exists to avoid.
      const envelope = { rooms: this.#targets, name, data };
      if (unreliable) envelope.unreliable = true;
      if (binary) envelope.binary = true;
      this.#publish(envelope);
    }
    this.#otel?.recordBroadcast(name, sent, published);
    return sent;
  }

  /**
   * Emits `name` to every matching client AND waits for each one's answer
   * (the peer registers one with `client.respond(name, fn)`). Resolves
   * `{ answers, errors, expected, incomplete }` — never rejects: a broadcast
   * question has many answerers, so per-client failures are data, not an
   * exception that discards the answers that DID arrive.
   *
   * With a cluster attached the question reaches every instance's members
   * too; `local()` keeps it on this one.
   */
  ask(name, data, options = {}) {
    if (typeof name !== 'string' || name.length === 0) {
      throw new ArgumentError('Event name must be a non-empty string');
    }
    // Narrowed to no rooms at all: nobody here, nobody anywhere — the same
    // short-circuit emit() has, extended to the cluster leg. Without it the
    // "WHERE id IN ()" mistake comes back through the wire: an empty rooms
    // array used to reach every client of every OTHER instance.
    if (this.#targets && this.#targets.length === 0) {
      if (options.onCount) options.onCount(0);
      return Promise.resolve({ answers: [], errors: [], expected: 0, incomplete: false });
    }
    const timeout = options.timeout > 0 ? options.timeout : DEFAULT_ASK_TIMEOUT;
    const local = this.#askLocal(name, data, timeout);
    if (options.onCount) options.onCount(local.expected);
    const remote =
      !this.#localOnly && this.#cluster
        ? this.#cluster.broadcastAsk(this.#targets, name, data, timeout)
        : Promise.resolve(EMPTY_ASK);
    return Promise.all([local.done, remote]).then((legs) => {
      const mine = legs[0];
      const theirs = legs[1];
      return {
        answers: mine.answers.concat(theirs.answers),
        errors: mine.errors.concat(theirs.errors),
        expected: local.expected + theirs.expected,
        incomplete: Boolean(theirs.incomplete),
      };
    });
  }

  // The local leg. The payload is serialized ONCE for the whole fan-out —
  // an ack needs a per-recipient id, but that is a suffix concatenation on
  // the shared prefix, not a second JSON.stringify of the data.
  #askLocal(name, data, timeout) {
    let prefix = null;
    let serialized = null;
    try {
      serialized = this.#eventData(name, data);
      // The suffix surgery below splices a per-recipient id into JSON text;
      // under a codec the whole packet is encoded per recipient instead —
      // a deliberate slow path, since only the codec knows its framing.
      const event = { type: 'event', name, data };
      if (!this.#codec) {
        prefix = (serialized === null ? JSON.stringify(event) : packetText(this.#carrier(), event, serialized)).slice(
          0,
          -1,
        );
      } else this.#codec.encode(reshaped(event, serialized)); // surface a circular payload NOW
    } catch (error) {
      this.#log.error({ err: error, event: 'broadcast.serialize', name });
      return { expected: 0, done: Promise.resolve({ answers: [], errors: [] }) };
    }
    const pending = [];
    if (!this.#targets || this.#targets.length > 0) {
      for (const client of this.#recipients()) {
        if (this.#excluded?.has(client)) continue;
        if (!client.persistent) continue;
        const id = client.generateId();
        try {
          const { codec } = client;
          let frame = null;
          if (codec?.negotiated === true) {
            const typed = types(client) ? typedData(client, `e:${name}`, data) : null;
            frame = codec.encode({ type: 'event', name, data, id }, typed ?? serialized, client.attachments);
          } else if (this.#codec) frame = this.#codec.encode(reshaped({ type: 'event', name, data, id }, serialized));
          else frame = `${prefix},"id":${JSON.stringify(id)}}`;
          client.sendRaw(frame);
        } catch (error) {
          this.#log.error({ err: error, event: 'broadcast.send', name });
          continue;
        }
        // Registered AFTER the write went through: a send that threw never
        // parks an answer slot that nothing will settle.
        pending.push(client.expectAnswer(id, timeout, name));
      }
    }
    const done = Promise.allSettled(pending).then((settled) => {
      const answers = [];
      const errors = [];
      for (let i = 0; i < settled.length; i++) {
        const outcome = settled[i];
        if (outcome.status === 'fulfilled') {
          answers.push(outcome.value);
          continue;
        }
        const failure = { message: outcome.reason?.message ?? 'Ask failed', code: outcome.reason?.code ?? 500 };
        if (outcome.reason?.details !== undefined) failure.details = outcome.reason.details;
        errors.push(failure);
      }
      return { answers, errors };
    });
    return { expected: pending.length, done };
  }
}

class RoomsBackplane {
  #backplane;
  #instance;
  #deliver;
  #log;
  #linger;
  #channels = new Map(); // channel -> { count, off, stale, timer, lingerTimer }
  #closed = false;
  // Loss detection. Every envelope this instance publishes carries its boot
  // `epoch` and a per-channel `seq`; a receiver keeps the last seq it saw
  // per (channel, publisher) and reports a jump as a gap — the broker
  // dropped something, or this instance was between subscriptions. At-most-
  // once stays the contract; the loss just stops being silent.
  #epoch;
  // The per-channel counters, in two generations: a channel published to
  // is looked up in `young` (one get, one increment — the hot path), then
  // in `old` and moved; when `young` reaches `maxTracked` it becomes
  // `old` and the previous `old` is dropped — so the table holds at most
  // 2 × maxTracked channels, not every room name this instance ever
  // published to (300k unique rooms held ~38 MiB). A channel published to
  // again after eviction starts a new count under `<epoch>.<rotation>`:
  // a receiver compares epochs for equality only, so it sees a restart
  // (its cursor resets), never a false gap. Channels of the first
  // generation carry the bare epoch — the wire is unchanged until a
  // rotation ever happens.
  #seq = new Map(); // channel -> { seq, epoch }
  #seqOld = new Map();
  #rotation = 0;
  #maxTracked;
  #peers = new Map(); // channel -> Map<instance, { epoch, seq }>
  #onGap;
  // Channels whose subscribe FAILED and is being retried: while any are
  // pending, cross-instance delivery on them is dark and `healthy` is
  // false — what a readiness probe should drain the node on.
  #pending = 0;
  // The envelope codec (src/compression/sync.js) the core built from
  // `rooms.compression`, or null: `encode(text)` on the way out, `decode`
  // on the way in. Injected, so this browser-bundled file carries none of
  // zlib, base64 or the option parsing.
  #envelope;
  #pack;
  #unpack;
  #levels = lineLevels();

  constructor({
    backplane,
    instance,
    deliver,
    log = globalThis.console,
    linger = DEFAULT_LINGER,
    epoch = Math.random().toString(36).slice(2, 10),
    onGap = null,
    envelope = null,
    pack = null,
    unpack = null,
    maxTracked = DEFAULT_MAX_TRACKED,
  }) {
    if (!Number.isInteger(maxTracked) || maxTracked < 1) {
      throw new ConfigError('RoomsBackplane: maxTracked must be a positive integer');
    }
    this.#backplane = backplane;
    this.#instance = instance;
    this.#deliver = deliver;
    this.#log = createLoggerWriter(log);
    this.#linger = linger > 0 ? linger : 0;
    this.#maxTracked = maxTracked;
    this.#epoch = `${epoch}`;
    this.#onGap = typeof onGap === 'function' ? onGap : null;
    this.#envelope = envelope;
    // A room's event in the protoarray codec's backplane envelope
    // (`wrpc-pa:<id>:`, protocol.md#backplane): `pack(envelope)` answers the
    // text, or null where the event's `codec.backplane` is off; `unpack`
    // reads one back — or answers, as a word, why this instance cannot.
    this.#pack = pack;
    this.#unpack = unpack;
  }

  /** The boot marker stamped on every envelope this instance publishes. */
  get epoch() {
    return this.#epoch;
  }

  get healthy() {
    return this.#pending === 0;
  }

  // The broadcast channel is retained for the process' whole life: an
  // instance with no rooms at all still has to hear server.broadcast().
  start() {
    this.retain(BROADCAST_CHANNEL);
  }

  retain(channel) {
    if (this.#closed) return;
    const entry = this.#channels.get(channel);
    if (entry) {
      entry.count++;
      entry.stale = false;
      // Re-populated inside the linger window: cancel the disposal, no
      // broker round trip happened at all.
      if (entry.lingerTimer) {
        clearTimeout(entry.lingerTimer);
        entry.lingerTimer = null;
      }
      return;
    }
    const record = { count: 1, off: null, stale: false, timer: null, lingerTimer: null };
    this.#channels.set(channel, record);
    this.#subscribe(channel, record, 0);
  }

  // Subscribes with capped-backoff RETRY on rejection. A rejected subscribe
  // used to delete the record outright, and nothing ever re-attempted:
  // while the room stayed populated the instance was permanently deaf on
  // its channel — and on BROADCAST_CHANNEL, permanently deaf to every
  // server.broadcast() — while looking perfectly healthy.
  #subscribe(channel, record, attempt) {
    const handler = (message) => this.#receive(channel, message);
    Promise.resolve()
      .then(() => this.#backplane.subscribe(channel, handler))
      .then(
        (off) => {
          if (attempt > 0) {
            this.#pending--;
            this.#log.warn({ event: 'backplane.recovered', channel, attempt });
          }
          record.off = typeof off === 'function' ? off : null;
          // The room emptied (or the server closed) while subscribe was in
          // flight — unsubscribe now that there is something to unsubscribe.
          if (record.stale || this.#closed) this.#dispose(channel, record);
        },
        (error) => {
          this.#log.error({ err: error, event: 'backplane.subscribe', channel, attempt });
          if (record.stale || this.#closed) {
            if (attempt > 0) this.#pending--;
            return void this.#channels.delete(channel);
          }
          if (attempt === 0) this.#pending++;
          // Jittered over the whole window: after a backplane outage every
          // instance used to retry in the same millisecond, attempt after
          // attempt.
          const delay = backoffDelay({ attempt, minDelay: 500, maxDelay: 30_000 });
          record.timer = setTimeout(() => {
            record.timer = null;
            this.#subscribe(channel, record, attempt + 1);
          }, delay);
          record.timer.unref?.();
        },
      );
  }

  release(channel) {
    const record = this.#channels.get(channel);
    if (!record) return;
    record.count--;
    if (record.count > 0) return;
    if (!record.off) {
      record.stale = true; // subscribe still in flight; dispose on arrival
      return;
    }
    // Linger before unsubscribing: for a single-member room (the per-user
    // pattern) every connect/disconnect used to be a SUBSCRIBE/UNSUBSCRIBE
    // pair on the broker, and every reconnect re-opened the documented
    // "published while between subscriptions" loss window. Holding the
    // emptied channel for a grace period collapses that churn to nothing.
    if (this.#linger > 0) {
      record.lingerTimer = setTimeout(() => {
        record.lingerTimer = null;
        if (record.count === 0 && !this.#closed) this.#dispose(channel, record);
      }, this.#linger);
      if (typeof record.lingerTimer.unref === 'function') record.lingerTimer.unref();
      return;
    }
    this.#dispose(channel, record);
  }

  #dispose(channel, record) {
    this.#peers.delete(channel);
    this.#channels.delete(channel);
    if (record.timer) {
      clearTimeout(record.timer);
      record.timer = null;
    }
    if (record.lingerTimer) {
      clearTimeout(record.lingerTimer);
      record.lingerTimer = null;
    }
    if (!record.off) return;
    try {
      const result = record.off();
      if (result && typeof result.catch === 'function') {
        result.catch((error) => this.#log.error({ err: error, event: 'backplane.unsubscribe', channel }));
      }
    } catch (error) {
      this.#log.error({ err: error, event: 'backplane.unsubscribe', channel });
    }
  }

  joinRoom(room) {
    this.retain(roomChannel(room));
  }

  leaveRoom(room) {
    this.release(roomChannel(room));
  }

  publish({ rooms, name, data, unreliable = false, binary = false }) {
    if (this.#closed) return;
    const single = rooms && rooms.length === 1;
    const channel = single ? roomChannel(rooms[0]) : BROADCAST_CHANNEL;
    const counter = this.#seq.get(channel) ?? this.#counter(channel);
    const seq = ++counter.seq;
    const envelope = {
      v: ENVELOPE_VERSION,
      instance: this.#instance,
      epoch: counter.epoch,
      seq,
      rooms: rooms ?? null,
      name,
      data,
    };
    // Additive: an older instance ignores the field and delivers reliably.
    if (unreliable) envelope.unreliable = true;
    let message = null;
    try {
      if (binary) {
        // Bytes in the data: the injected envelope carries them (the core's
        // always can). Without one — a registry wired by hand — the
        // cross-instance half is named, not silently corrupted.
        if (typeof this.#envelope?.encodeBytes !== 'function') {
          return void this.#log.warn({ event: 'backplane.bytes', name });
        }
        message = this.#envelope.encodeBytes(envelope, channel);
      } else {
        message = (this.#pack === null ? null : this.#pack(envelope)) ?? JSON.stringify(envelope);
      }
    } catch (error) {
      // Non-serializable payload: local delivery already happened, so this
      // is a cross-instance loss, not a lost event.
      return void this.#log.error({ err: error, event: 'backplane.serialize', name });
    }
    // The channel rides along for a sealing envelope, which binds it. A
    // sealer that cannot (a keyring without its current key) is named as
    // such, and the event stays local: never plaintext across the wire.
    if (!binary && this.#envelope !== null) {
      try {
        message = this.#envelope.encode(message, channel);
      } catch (error) {
        return void this.#log.error({ err: error, event: 'backplane.seal', name });
      }
    }
    try {
      const result = this.#backplane.publish(channel, message);
      if (result && typeof result.catch === 'function') {
        result.catch((error) => this.#log.error({ err: error, event: 'backplane.publish', channel }));
      }
    } catch (error) {
      // A broken backplane must never break local delivery.
      this.#log.error({ err: error, event: 'backplane.publish', channel });
    }
  }

  // An envelope this instance cannot read, and why (`reason`): its
  // compression codec is not held here, or the packet codec's envelope is
  // not read — no codec on this instance, a version or a schema it does not
  // know, data that does not read. Named, because the alternative is an
  // event that silently never arrives; and the first of a reason aloud, the
  // rest at debug for a while — in a rollout done out of order it is a line
  // for every event every other instance publishes.
  #encoded(channel, reason) {
    this.#log[this.#levels(reason)]({ event: 'backplane.encoded', channel, reason });
  }

  #receive(channel, message) {
    if (this.#closed) return;
    let text = message;
    if (typeof message === 'string') {
      // An encoded envelope this instance cannot read — no codec, another
      // instance's, a body that does not inflate: named, because the
      // alternative is an event that silently never arrives, the
      // rolling-deploy symptom this option's documentation warns about.
      if (this.#envelope !== null) text = this.#envelope.decode(message, channel);
      else if (message.charCodeAt(0) === 119 && message.startsWith('wrpc-enc:')) text = null;
      if (text === null) return void this.#encoded(channel, 'compression');
      // Refused by a sealing envelope, which reported why — or our own echo.
      if (text === undefined) return;
      // Still sealed: this instance holds no keys (with or without a
      // compression codec, which passes through what is not its own), and
      // says so — JSON never starts with a `w`, so the test is one compare.
      if (typeof text === 'string' && text.charCodeAt(0) === 119 && text.startsWith('wrpc-sealed:')) {
        return void this.#log.warn({ event: 'backplane.sealed', channel });
      }
    }
    let envelope = text;
    if (typeof text === 'string') {
      // The codec's envelope: read by an instance that runs the codec — one
      // that does not is the rollout's first step left out, and says so.
      if (text.charCodeAt(0) === 119 && text.startsWith('wrpc-pa:')) {
        envelope = this.#unpack === null ? 'codec' : this.#unpack(text);
        if (typeof envelope === 'string') return void this.#encoded(channel, envelope);
      } else envelope = jsonParse(text);
    }
    if (!envelope || typeof envelope !== 'object') return;
    // Echo suppression: every instance sees its own publishes.
    if (envelope.instance === this.#instance) return;
    const { rooms, name, data } = envelope;
    if (typeof name !== 'string' || name.length === 0) return;
    if (rooms !== null && rooms !== undefined && !Array.isArray(rooms)) return;
    this.#track(channel, envelope);
    try {
      this.#deliver(rooms ?? null, name, data, envelope.unreliable === true);
    } catch (error) {
      this.#log.error({ err: error, event: 'backplane.deliver', name });
    }
  }

  // Sequence tracking per (channel, publisher). A jump within one epoch is
  // a gap and is reported once with the count of envelopes missed; a new
  // epoch (the publisher restarted) resets the count rather than reporting
  // its whole history as lost; an envelope without the fields (an older
  // instance) is delivered untracked. Out-of-order arrival never regresses
  // the cursor, so a late envelope is not reported as a second gap.
  // The cold half of the counter lookup: a channel not in the young
  // generation is taken over from the old one, or started — under the
  // rotation's epoch when the table has ever rotated — and the young
  // generation rotates first when it is full.
  #counter(channel) {
    let counter = this.#seqOld.get(channel);
    if (counter !== undefined) this.#seqOld.delete(channel);
    if (this.#seq.size >= this.#maxTracked) {
      this.#seqOld = this.#seq;
      this.#seq = new Map();
      this.#rotation++;
    }
    // Started AFTER the rotation, so a channel begun in generation n
    // carries n: a count that restarts under the bare epoch would look
    // late to a receiver holding the evicted count's cursor.
    if (counter === undefined) {
      counter = { seq: 0, epoch: this.#rotation === 0 ? this.#epoch : `${this.#epoch}.${this.#rotation}` };
    }
    this.#seq.set(channel, counter);
    return counter;
  }

  #track(channel, envelope) {
    const { instance, epoch, seq } = envelope;
    if (typeof seq !== 'number' || typeof epoch !== 'string') return;
    let peers = this.#peers.get(channel);
    if (peers === undefined) {
      peers = new Map();
      this.#peers.set(channel, peers);
    }
    const peer = peers.get(instance);
    if (peer === undefined) {
      if (peers.size >= MAX_PEERS) peers.delete(peers.keys().next().value);
      return void peers.set(instance, { epoch, seq });
    }
    if (peer.epoch !== epoch) {
      peer.epoch = epoch;
      peer.seq = seq;
      return;
    }
    if (seq <= peer.seq) return;
    const missed = seq - peer.seq - 1;
    peer.seq = seq;
    if (missed > 0 && this.#onGap !== null) {
      try {
        this.#onGap({ channel, instance, missed, seq });
      } catch (error) {
        this.#log.error({ err: error, event: 'backplane.gap' });
      }
    }
  }

  // Unsubscribes every channel this server holds. The backplane itself is
  // NOT closed: it was injected, so its lifetime belongs to the caller.
  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#seq.clear();
    this.#seqOld.clear();
    const channels = Array.from(this.#channels);
    for (let i = 0; i < channels.length; i++) {
      const channel = channels[i][0];
      const record = channels[i][1];
      if (record.off) {
        this.#dispose(channel, record);
        continue;
      }
      // Not subscribed. Either its subscribe is in flight — it disposes of
      // itself on arrival — or it failed and a retry is armed: that timer
      // used to fire after close, subscribe on a backplane the owner had
      // already shut, and log its outcome into a finished shutdown.
      record.stale = true;
      if (record.timer === null) continue;
      clearTimeout(record.timer);
      record.timer = null;
      this.#pending--;
      this.#channels.delete(channel);
    }
  }
}

module.exports = {
  BROADCAST_CHANNEL,
  ENVELOPE_VERSION,
  roomChannel,
  checkRoom,
  RoomRegistry,
  Broadcast,
  RoomsBackplane,
};
