'use strict';

// The built-in signaling unit: what a wrpc server adds to its router so its
// WS clients can find each other and exchange WebRTC descriptions and
// candidates through it. One unit, four methods and one inbound event:
//
//   whoami({ id?, instance? })  -> { id }                      identify: the caller's peer id
//   join({ room, data })        -> { id, room, members }       join a roster room (data.peer/room/claims reserved)
//   leave({ room })             -> { room, left }
//   members({ room })           -> [{ id, instance, address, data }]   the roster, caller excluded — members only
//   on.signal { to, address?, room, message }    relayed to `to` as `<unit>/signal`
//   emits: signal { from, instance, address, to, toInstance, room, message }
//          join   { room, id, instance, address, data }
//          leave  { room, id, instance, address, reason: 'left' | 'disconnect' | 'replaced' }
//          replaced { id }      this connection lost its peer id to a newer one
//   with `assertions` configured, two more:
//   assert({ fingerprint })     -> { assertion, iat, exp }   a signed token: this peer id, this certificate
//   keys()                      -> { keys: [JWK] }           the public keys (access 'public')
//
// Identity. A peer's id is what the `identity` strategy says: by default the
// signaling connection's client id (instance-prefixed, server-issued —
// nobody can claim another's), or whatever the application derives from
// the context (a user id from the session, say), with the id the client
// proposed in whoami as one input. The id is stable across signaling
// reconnects when the strategy is; what tells two incarnations of the same
// id apart (a new tab, a replaced one) is `instance`, a discriminator the
// client generates once per signaler and the server merely carries.
//
// Addressing. RpcServer.sendTo routes by the instance prefix of a CLIENT id
// (an app-level id would route nowhere), so every roster member, join and
// signal carries `address` — the routable client id — and a relayed signal
// is delivered to the `address` the sender learned from the roster, with a
// cold by-id resolution (the local registry, then the room's descriptors)
// only for a connect() by name. Rooms live under `prefix` in the room
// registry, so a signaling room never collides with an application room,
// and every relay is bounded by a membership: `signal` reaches `to` only
// while both peers are in the room.
//
// Everything here is a plain router unit over public core seams — Client
// rooms, Broadcast, RpcServer.sendTo — so it clusters for free: the roster
// is cluster.fetchClients (which answers locally, at once, without a
// backplane), and the per-connection state travels as client.data.rtc.

const { procedure } = require('../rpc/router.js');
const { isSignalMessage, SIGNAL_MESSAGE_TYPES } = require('./signaler.js');
const { normalizeFingerprint } = require('./assertions.js');
const { createAssertionIssuer } = require('./assertion-issuer.js');
const { MAX_ID_LENGTH, isPeerId } = require('./ids.js');
const { ConfigError, ArgumentError, WrpcError } = require('../errors.js');

const DEFAULT_NAME = 'signaling';
const DEFAULT_PREFIX = 'rtc:';
const MAX_ROOM_LENGTH = 256;
const DUPLICATE = ['replace', 'refuse'];

// Ids and instances become Map keys, session tokens, log fields and URLs
// on every peer: bounded the same way (ids.js — one number for both halves).
const isId = isPeerId;

// What a peer says about itself at join lands beside `peer`, `room` and
// `claims` in every other peer's session data (PeerHost.attach writes those
// over it): the three names are not a peer's to say.
const RESERVED_JOIN_DATA = ['peer', 'room', 'claims'];

// Ceilings on what one connection can make the relay hold or do, on by
// default (the unit is new): rooms joined at once, the bytes of a join's
// `data` (replicated to every instance), the bytes of a relayed signal,
// and the room lookups in flight for signals to peers this instance does
// not hold. `false` switches one off.
const DEFAULT_LIMITS = { maxRooms: 32, maxDataBytes: 4096, maxSignalBytes: 65536, maxResolves: 4 };
// The room lookups one unit may have in flight, whoever started them.
const MAX_LOOKUPS = 256;

// Rooms are peer-named. Bounded, non-empty, and never a string that could
// address a prototype when used as an object key downstream.
const checkRoom = (room) => {
  if (typeof room !== 'string' || room.length === 0 || room.length > MAX_ROOM_LENGTH) {
    throw new ArgumentError(`room must be a non-empty string of at most ${MAX_ROOM_LENGTH} characters`);
  }
  return room;
};

const checkId = (value, what) => {
  if (!isId(value)) {
    throw new ArgumentError(`${what} must be a non-empty string of at most ${MAX_ID_LENGTH} characters`);
  }
  return value;
};

const optionalId = (value, what) => (value === undefined || value === null ? null : checkId(value, what));

// The per-connection signaling state lives on client.data.rtc — a
// null-prototype record — so it travels inside the cluster's client
// descriptors (client.data is what fetchClients replicates) and the roster
// can be assembled from descriptors alone, local or remote.
//   { id, instance, since, revoked, rooms: { [room]: joinData } }
const rtcOf = (client) => {
  const rtc = client.data?.rtc;
  return typeof rtc === 'object' && rtc !== null && typeof rtc.id === 'string' ? rtc : null;
};

const dataFor = (rtc, room) => {
  const rooms = rtc?.rooms;
  if (typeof rooms !== 'object' || rooms === null || !Object.hasOwn(rooms, room)) return null;
  return rooms[room];
};

const inputRoom = (args) => {
  if (typeof args !== 'object' || args === null) throw new ArgumentError('expected { room }');
  return { room: checkRoom(args.room) };
};

const inputJoin = (args) => {
  const { room } = inputRoom(args);
  const data = args.data === undefined ? null : args.data;
  if (data !== null && typeof data === 'object') {
    for (let i = 0; i < RESERVED_JOIN_DATA.length; i++) {
      const key = RESERVED_JOIN_DATA[i];
      if (Object.hasOwn(data, key)) throw new ArgumentError(`data.${key} is reserved`);
    }
  }
  return { room, data };
};

const inputWhoami = (args) => {
  if (args === undefined || args === null) return { proposed: null, instance: null };
  if (typeof args !== 'object') throw new ArgumentError('expected { id?, instance? }');
  return { proposed: optionalId(args.id, 'id'), instance: optionalId(args.instance, 'instance') };
};

const inputAssert = (args) => {
  if (typeof args !== 'object' || args === null) throw new ArgumentError('expected { fingerprint }');
  const fingerprint = normalizeFingerprint(args.fingerprint);
  if (fingerprint === null) throw new ArgumentError("fingerprint must look like 'sha-256 AB:CD:...'");
  return { fingerprint };
};

const normalizeLimits = (limits) => {
  if (limits === null || limits === undefined) return { ...DEFAULT_LIMITS };
  if (typeof limits !== 'object' || Array.isArray(limits)) {
    throw new ConfigError('createSignalingUnit: limits must be an object');
  }
  const out = { ...DEFAULT_LIMITS };
  const keys = Object.keys(DEFAULT_LIMITS);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const value = limits[key];
    if (value === undefined) continue;
    if (value !== false && !(Number.isInteger(value) && value > 0)) {
      throw new ConfigError(`createSignalingUnit: limits.${key} must be a positive integer or false`);
    }
    out[key] = value;
  }
  return out;
};

// An upper bound on JSON.stringify(value).length without serializing, for
// the shape a signal has — scalars, and one level of nested object (a
// description's type and sdp, a candidate's fields); -1 for anything
// deeper. The exact length is taken only when the bound is over the limit
// (the model of sanitizeMeta in rpc/dispatcher.js).
const scalarBound = (entry) => {
  const type = typeof entry;
  if (type === 'string') return entry.length * 6 + 2;
  if (type === 'number' || type === 'boolean') return 24;
  if (entry === null) return 4;
  return -1;
};
const objectBound = (entry) => {
  let size = 2;
  const keys = Object.keys(entry);
  for (let i = 0; i < keys.length; i++) {
    const innerSize = scalarBound(entry[keys[i]]);
    if (innerSize < 0) return -1;
    size += keys[i].length * 6 + 6 + innerSize;
  }
  return size;
};
const signalUpperBound = (message) => {
  let bound = 2;
  const keys = Object.keys(message);
  for (let i = 0; i < keys.length; i++) {
    bound += keys[i].length * 6 + 6;
    const entry = message[keys[i]];
    let size = scalarBound(entry);
    if (size < 0 && typeof entry === 'object' && !Array.isArray(entry)) size = objectBound(entry);
    if (size < 0) return -1;
    bound += size;
  }
  return bound;
};
const tooLarge = (value, limit) => {
  if (limit === false) return false;
  const bound = signalUpperBound(value);
  return (bound < 0 || bound > limit) && JSON.stringify(value).length > limit;
};

const inputSignal = (args) => {
  if (typeof args !== 'object' || args === null) throw new ArgumentError('expected { to, room, message }');
  const { to, message } = args;
  checkId(to, 'to');
  if (!isSignalMessage(message)) {
    throw new ArgumentError(`message.type must be one of ${SIGNAL_MESSAGE_TYPES.join(', ')}`);
  }
  const room = args.room === undefined || args.room === null ? null : checkRoom(args.room);
  return { to, address: optionalId(args.address, 'address'), room, message };
};

/**
 * The signaling unit as a router definition fragment: spread it into
 * defineRouter's units, `{ ...createSignalingUnit() }`. Options:
 *   name      unit name (default 'signaling'); the client helper must agree
 *   access    'session' (default) or 'public' — applied to every method
 *   identity  async (context, { proposed }) -> string — the peer id of a
 *             connection; default: its client id, the proposal ignored
 *   duplicate 'replace' (default): a second connection identifying as an id
 *             this instance already holds takes it over, the first is told
 *             `replaced`; 'refuse': the second is answered 409. Node-local:
 *             a cluster-wide claim belongs in the identity strategy.
 *   authorize async (context, { action, room, data?, to?, message? }) — a
 *             hook run before join and before every relayed signal; return
 *             false to refuse with 403, or throw a coded error of your own
 *   relay     'room' (default): a signal reaches `to` only while sender and
 *             receiver share the room; 'any': any connected client by id
 *   prefix    the room-registry namespace (default 'rtc:')
 *   assertions { key, kid?, ttl?, issuer?, claims? } — issue trust
 *             assertions (see assertions.js): `key` a private ES256 JWK or
 *             CryptoKey pair, `claims(context)` extra claims to sign in
 *             (roles, say). Adds `assert` and the public `keys` method.
 *   limits    { maxRooms, maxDataBytes, maxSignalBytes, maxResolves } —
 *             per-connection ceilings (32, 4096, 65536, 4); `false` off
 */
const createSignalingUnit = (options = {}) => {
  const {
    name = DEFAULT_NAME,
    access = 'session',
    identity = null,
    duplicate = 'replace',
    authorize = null,
    relay = 'room',
    prefix = DEFAULT_PREFIX,
    assertions = null,
  } = options;
  const limits = normalizeLimits(options.limits);
  if (typeof name !== 'string' || name.length === 0 || name.includes('/') || name.includes('.')) {
    throw new ConfigError('createSignalingUnit: name must be a unit name without "/" or "."');
  }
  if (access !== 'session' && access !== 'public') {
    throw new ConfigError("createSignalingUnit: access must be 'session' or 'public'");
  }
  if (identity !== null && typeof identity !== 'function') {
    throw new ConfigError('createSignalingUnit: identity must be a function');
  }
  if (!DUPLICATE.includes(duplicate)) {
    throw new ConfigError(`createSignalingUnit: duplicate must be one of ${DUPLICATE.join(', ')}`);
  }
  if (authorize !== null && typeof authorize !== 'function') {
    throw new ConfigError('createSignalingUnit: authorize must be a function');
  }
  if (relay !== 'room' && relay !== 'any') throw new ConfigError("createSignalingUnit: relay must be 'room' or 'any'");
  if (typeof prefix !== 'string') throw new ConfigError('createSignalingUnit: prefix must be a string');
  if (assertions !== null && (typeof assertions !== 'object' || Array.isArray(assertions))) {
    throw new ConfigError('createSignalingUnit: assertions must be an object');
  }
  if (assertions !== null && assertions.claims !== undefined && typeof assertions.claims !== 'function') {
    throw new ConfigError('createSignalingUnit: assertions.claims must be a function');
  }
  const issuer =
    assertions === null
      ? null
      : createAssertionIssuer({
          key: assertions.key,
          kid: assertions.kid,
          ttl: assertions.ttl,
          issuer: assertions.issuer,
        });
  const extraClaims = assertions?.claims ?? null;

  const roomOf = (room) => prefix + room;
  const event = (kind) => `${name}/${kind}`;

  // The peers identified on THIS instance, by peer id. Cleared when the
  // connection closes, unless the id was taken over meanwhile.
  const registry = new Map();

  const allow = async (context, info) => {
    if (authorize === null) return;
    const verdict = await authorize(context, info);
    if (verdict === false) throw new WrpcError(`${name}: ${info.action} refused`, { code: 403 });
  };

  // Re-checked after every await: a call from a connection that lost its
  // id while the call was in flight must not act under it.
  const owns = (client, rtc) => {
    if (rtc.revoked === true || registry.get(rtc.id) !== client) {
      throw new WrpcError(`${name}: replaced`, { code: 409 });
    }
  };

  const member = (rtc, address, room) => ({ id: rtc.id, instance: rtc.instance, address, data: dataFor(rtc, room) });

  // Takes `id` away from `holder` for a newer connection. The same
  // incarnation coming back (a reconnect whose old socket is not yet dead)
  // leaves silently — its id is still present; a different one is
  // announced as a `replaced` leave, so the other peers drop the links they
  // hold to the old incarnation.
  const replace = (holder, server, incoming) => {
    const rtc = rtcOf(holder);
    rtc.revoked = true;
    const same = rtc.instance !== null && rtc.instance === incoming;
    for (const full of holder.rooms) {
      if (!full.startsWith(prefix)) continue;
      holder.leave(full);
      if (same) continue;
      server.to(full).emit(event('leave'), {
        room: full.slice(prefix.length),
        id: rtc.id,
        instance: rtc.instance,
        address: holder.id,
        reason: 'replaced',
      });
    }
    rtc.rooms = Object.create(null);
    holder.sendEvent(event('replaced'), { id: rtc.id });
  };

  // One identification per connection: whoami does it explicitly, join and
  // signal lazily. Idempotent for the same id; a different proposal is 409.
  const identify = async (context, proposed = null, instance = null) => {
    const { client, server } = context;
    const current = rtcOf(client);
    if (current) {
      if (current.revoked === true) throw new WrpcError(`${name}: replaced`, { code: 409 });
      if (proposed !== null && proposed !== current.id) {
        throw new WrpcError(`${name}: already identified`, { code: 409 });
      }
      return current;
    }
    const id = identity === null ? client.id : await identity(context, { proposed });
    if (!isId(id)) throw new WrpcError(`${name}: identity must return a non-empty string`, { code: 500 });
    // Two whoami calls in flight on one connection: the second to land
    // adopts the first's answer.
    const raced = rtcOf(client);
    if (raced) {
      if (raced.id !== id) throw new WrpcError(`${name}: already identified`, { code: 409 });
      return raced;
    }
    const holder = registry.get(id);
    if (holder && holder !== client) {
      if (duplicate === 'refuse') throw new WrpcError(`${name}: '${id}' is already connected`, { code: 409 });
      replace(holder, server, instance);
    }
    const rtc = { __proto__: null, id, instance, since: Date.now(), revoked: false, rooms: Object.create(null) };
    client.data.rtc = rtc;
    registry.set(id, client);
    client.once('close', () => {
      if (registry.get(id) === client) registry.delete(id);
    });
    return rtc;
  };

  // The roster of `room` minus the asking connection, from cluster
  // descriptors: one code path whether or not a backplane exists. Two
  // descriptors with one peer id (a duplicate on another node) collapse to
  // the newest.
  const roster = async (server, room, self) => {
    const descriptors = await server.cluster.fetchClients({ room: roomOf(room) });
    const members = new Map();
    for (let i = 0; i < descriptors.length; i++) {
      const descriptor = descriptors[i];
      if (descriptor.id === self.id) continue;
      const rtc = rtcOf(descriptor);
      if (rtc?.revoked === true) continue;
      const id = rtc ? rtc.id : descriptor.id;
      if (id === self.peer) continue;
      const since = rtc ? rtc.since : 0;
      const known = members.get(id);
      if (known && known.since >= since) continue;
      members.set(id, {
        since,
        member: { id, instance: rtc ? rtc.instance : null, address: descriptor.id, data: dataFor(rtc, room) },
      });
    }
    const list = [];
    for (const entry of members.values()) list.push(entry.member);
    return list;
  };

  // Where a signal to peer `to` goes: the local holder of the id, else the
  // `address` the sender learned from the roster (sendTo routes it by its
  // instance prefix), else — room relay only — the room's descriptors.
  // The room lookups in flight, one per room: every signal to a peer this
  // instance does not hold used to be a cluster-wide fetch of its own — a
  // burst of them to a peer that left was a burst of fetches on every node.
  //
  // `maxResolves` is what ONE connection may have started and not seen
  // answered — counted per connection (`resolving`, beside this map and not
  // in `client.data`, which is replicated), as the option and the guide say. It used to be the size of this map: four lookups in
  // flight for the whole unit, so one client signalling into four rooms
  // whose peers had left held all four, and every other client's signal to
  // a peer on another instance was answered 503. What the unit as a whole
  // may have in flight is MAX_LOOKUPS, far enough above one connection's
  // share that no single one can take it.
  const lookups = new Map();
  const resolving = new WeakMap();
  const fetchRoom = (server, room, client) => {
    const key = roomOf(room);
    const shared = lookups.get(key);
    if (shared) return shared;
    const mine = resolving.get(client) ?? 0;
    if ((limits.maxResolves !== false && mine >= limits.maxResolves) || lookups.size >= MAX_LOOKUPS) {
      throw new WrpcError(`${name}: too many lookups in flight`, { code: 503 });
    }
    resolving.set(client, mine + 1);
    const pending = server.cluster.fetchClients({ room: key }).finally(() => {
      lookups.delete(key);
      resolving.set(client, resolving.get(client) - 1);
    });
    lookups.set(key, pending);
    return pending;
  };

  const resolve = async (server, to, address, room, client) => {
    const local = registry.get(to);
    if (local) return { address: local.id, instance: rtcOf(local).instance };
    if (address !== null && !server.getClient(address)) return { address, instance: null };
    if (relay !== 'room') return null;
    const descriptors = await fetchRoom(server, room, client);
    let found = null;
    for (let i = 0; i < descriptors.length; i++) {
      const rtc = rtcOf(descriptors[i]);
      if (!rtc || rtc.revoked === true || rtc.id !== to) continue;
      if (!found || rtc.since > found.since) {
        found = { since: rtc.since, address: descriptors[i].id, instance: rtc.instance };
      }
    }
    return found;
  };

  const unit = {
    whoami: procedure({
      access,
      input: inputWhoami,
      signature: { args: { id: 'string', instance: 'string' }, returns: { id: 'string' } },
      handler: async (context, { proposed, instance }) => {
        const rtc = await identify(context, proposed, instance);
        return { id: rtc.id };
      },
    }),

    join: procedure({
      access,
      input: inputJoin,
      signature: {
        args: { room: 'string', data: 'unknown' },
        returns: { id: 'string', room: 'string', members: 'object[]' },
      },
      handler: async (context, { room, data }) => {
        const { client, server } = context;
        if (limits.maxDataBytes !== false && data !== null && JSON.stringify(data).length > limits.maxDataBytes) {
          throw new WrpcError(`${name}: join data too large`, { code: 413 });
        }
        const rtc = await identify(context);
        // A room already joined — or being joined — is not another room. The
        // rooms being joined count: the `allow` hook is awaited between this
        // check and the write below, and joins sent together all passed the
        // check before any of them wrote (ten joins under maxRooms 2 were ten
        // rooms).
        const joining = (rtc.joining ??= new Set());
        if (limits.maxRooms !== false && rtc.rooms[room] === undefined && !joining.has(room)) {
          // One joined twice at once is in both for a moment, and is one room.
          let count = 0;
          for (const key in rtc.rooms) if (key) count++;
          for (const other of joining) if (rtc.rooms[other] === undefined) count++;
          if (count >= limits.maxRooms) throw new WrpcError(`${name}: too many rooms`, { code: 429 });
        }
        joining.add(room);
        try {
          await allow(context, { action: 'join', room, data });
        } finally {
          joining.delete(room);
        }
        owns(client, rtc);
        rtc.rooms[room] = data;
        // Join, announce, then read the roster: a peer joining at the same
        // moment is in the roster or hears the announcement (or, across a
        // backplane, both — the mesh treats a repeated join as one).
        const fresh = client.join(roomOf(room));
        if (fresh) {
          const announce = { room, ...member(rtc, client.id, room) };
          server.to(roomOf(room)).except(client).emit(event('join'), announce);
        }
        const members = await roster(server, room, { id: client.id, peer: rtc.id });
        return { id: rtc.id, room, members };
      },
    }),

    leave: procedure({
      access,
      input: inputRoom,
      signature: { args: { room: 'string' }, returns: { room: 'string', left: 'boolean' } },
      handler: async (context, { room }) => {
        const { client, server } = context;
        const rtc = rtcOf(client);
        if (rtc) delete rtc.rooms[room];
        const left = client.leave(roomOf(room));
        if (left && rtc?.revoked !== true) {
          server.to(roomOf(room)).emit(event('leave'), {
            room,
            id: rtc ? rtc.id : client.id,
            instance: rtc ? rtc.instance : null,
            address: client.id,
            reason: 'left',
          });
        }
        return { room, left };
      },
    }),

    members: procedure({
      access,
      input: inputRoom,
      signature: { args: { room: 'string' }, returns: 'object[]' },
      handler: async (context, { room }) => {
        const { client } = context;
        // A roster is for the room's members — the bound every relayed
        // signal already has, and what keeps a room from being enumerated
        // (one cluster-wide fetch a call) by anyone who knows its name.
        if (!client.in(roomOf(room))) throw new WrpcError(`members: not a member of '${room}'`, { code: 403 });
        const rtc = rtcOf(client);
        return roster(context.server, room, { id: client.id, peer: rtc ? rtc.id : client.id });
      },
    }),

    on: {
      signal: procedure({
        access,
        input: inputSignal,
        signature: { args: { to: 'string', address: 'string', room: 'string', message: 'object' } },
        handler: async (context, { to, address, room, message }) => {
          const { client, server } = context;
          if (tooLarge(message, limits.maxSignalBytes)) throw new WrpcError(`${name}: signal too large`, { code: 413 });
          const rtc = await identify(context);
          if (relay === 'room') {
            if (room === null) throw new WrpcError('signal: room is required', { code: 400 });
            if (!client.in(roomOf(room))) throw new WrpcError(`signal: not a member of '${room}'`, { code: 403 });
          }
          await allow(context, { action: 'signal', room, to, message });
          owns(client, rtc);
          const target = await resolve(server, to, address, room, client);
          owns(client, rtc);
          const bounded = relay === 'room' ? { room: roomOf(room) } : {};
          const payload = {
            from: rtc.id,
            instance: rtc.instance,
            address: client.id,
            to,
            toInstance: target ? target.instance : null,
            room,
            message,
          };
          const delivered = target !== null && server.sendTo(target.address, event('signal'), payload, bounded);
          // A trickle candidate that crossed the peer's leave, mostly — a
          // routine race, not a warning per candidate.
          if (!delivered) client.log.debug({ event: 'signaling.undeliverable', to, room, type: message.type });
        },
      }),
    },

    ...(issuer === null
      ? {}
      : {
          assert: procedure({
            access,
            input: inputAssert,
            signature: {
              args: { fingerprint: 'string' },
              returns: { assertion: 'string', iat: 'number', exp: 'number' },
            },
            handler: async (context, { fingerprint }) => {
              const { client } = context;
              // In order, not Promise.all: identify() may be the connection's
              // FIRST identification (a client that calls assert before
              // whoami), and the claims hook reads the result from
              // context.client.data.rtc. Once identified, identify() settles
              // on a microtask, so running them together would save nothing
              // and would run the hook for a connection about to be refused.
              const rtc = await identify(context);
              const custom = extraClaims === null ? null : await extraClaims(context);
              owns(client, rtc);
              if (custom !== null && (typeof custom !== 'object' || Array.isArray(custom))) {
                throw new WrpcError(`${name}: assertions.claims must return an object`, { code: 500 });
              }
              return issuer.sign({ ...custom, sub: rtc.id, fp: fingerprint });
            },
          }),
          // Public on purpose: a peer fetches the keys before it has a
          // session of its own, and they are public keys.
          keys: procedure({
            access: 'public',
            signature: { returns: { keys: 'object[]' } },
            handler: async () => ({ keys: await issuer.publicKeys() }),
          }),
        }),

    emits: {
      signal: {
        data: {
          from: 'string',
          instance: 'string',
          address: 'string',
          to: 'string',
          toInstance: 'string',
          room: 'string',
          message: 'object',
        },
      },
      join: { data: { room: 'string', id: 'string', instance: 'string', address: 'string', data: 'unknown' } },
      leave: { data: { room: 'string', id: 'string', instance: 'string', address: 'string', reason: 'string' } },
      replaced: { data: { id: 'string' } },
    },
  };

  return { [name]: unit };
};

/**
 * The router-level connection hooks that make a dropped signaling
 * connection LEAVE its rooms in front of the other members — unless its id
 * was taken over by a newer connection meanwhile, in which case the peer is
 * still there and nothing is announced. Compose into defineRouter(units,
 * { hooks }): `hooks: createSignalingHooks()`, or append `.onDisconnect` to
 * your own list. `name`/`prefix` must match the unit's.
 */
const createSignalingHooks = (options = {}) => {
  const { name = DEFAULT_NAME, prefix = DEFAULT_PREFIX } = options;
  if (typeof name !== 'string' || name.length === 0) {
    throw new ConfigError('createSignalingHooks: name must be a string');
  }
  if (typeof prefix !== 'string') throw new ConfigError('createSignalingHooks: prefix must be a string');
  const leave = `${name}/leave`;
  return {
    onDisconnect: (client, payload) => {
      const rooms = payload?.rooms;
      if (!rooms || typeof rooms[Symbol.iterator] !== 'function') return;
      const rtc = rtcOf(client);
      if (rtc?.revoked === true) return;
      const id = rtc ? rtc.id : client.id;
      const instance = rtc ? rtc.instance : null;
      for (const full of rooms) {
        if (typeof full !== 'string' || !full.startsWith(prefix)) continue;
        client.server.to(full).emit(leave, {
          room: full.slice(prefix.length),
          id,
          instance,
          address: client.id,
          reason: 'disconnect',
        });
      }
    },
  };
};

module.exports = {
  MAX_ID_LENGTH,
  DEFAULT_SIGNALING_NAME: DEFAULT_NAME,
  DEFAULT_SIGNALING_PREFIX: DEFAULT_PREFIX,
  createSignalingUnit,
  createSignalingHooks,
};
