'use strict';

// Typed payloads, the host's half (protocol.md#typed-payloads): which of
// the payload keys a client offered on a ping (`pt`: `[key, schema id]`
// each) this host writes and reads typed on that connection. A key is
// taken where the router holds a schema for it that the negotiated codec
// compiles to the SAME id, its level's `codec` setting types that part, on
// this carrier — and the connection's form can write it (the binary one
// needs protoarray's binary wire). What the pong answers is the indices of
// the offer taken; the connection's table holds them from here on.
//
// Engine-agnostic and protoarray-agnostic: the codec compiles, the router
// knows the schemas and the settings, the table is the connection's codec's.

const { clip, levelFor } = require('./errors.js');
const { serializedData, framesBytes } = require('./server-transport.js');
const { hasBytes, encodeAttachments } = require('../attachments.js');

// The `codec.carriers` name of a transport's kind.
const CARRIER_OF = {
  __proto__: null,
  ws: 'ws',
  http: 'http',
  sse: 'sse',
  event: 'port',
  wt: 'wt',
  webrtc: 'webrtc',
  broker: 'broker',
};
// An offer is the peer's: more keys than an application has are no keys.
const MAX_OFFER = 4096;
const NOTHING = Object.freeze([]);

// The agreements a host has made, by its codec and router: the offer as it
// was written, on a carrier and in a form → the table of it, sealed, and
// the indices taken. The clients of an application make the same offer —
// a few hundred keys, the same ones — and a table for each of them was
// the same two maps again: 58 KiB a connection for 800 keys, and 250 µs to
// fill them. A second connection with that offer is handed the first one's
// table. The offer is the key as text, never a digest: a collision would
// read a payload by another schema.
const AGREEMENTS = new WeakMap();
const MAX_AGREEMENTS = 64;
// An offer is the peer's text, and a kept one is this host's memory: only an
// offer of ordinary size is kept (4096 keys of sixty characters fit), and
// only one that named a payload of this router — so what a peer can make a
// host hold is 64 such texts, 16 MiB at the very most, never 64 messages of
// whatever `maxMessage` lets through.
const MAX_OFFER_TEXT = 256 * 1024;

const agreementsOf = (codec, router) => {
  let byRouter = AGREEMENTS.get(codec);
  if (byRouter === undefined) AGREEMENTS.set(codec, (byRouter = new WeakMap()));
  let made = byRouter.get(router);
  // A router whose units changed since (`addUnit`) agrees anew.
  if (made === undefined || made.epoch !== router.epoch) {
    made = { epoch: router.epoch, offers: new Map() };
    byRouter.set(router, made);
  }
  return made.offers;
};

// The newest MAX_AGREEMENTS are kept, a hit counting as new: an offer per
// build of a client, times the carriers and forms it connects by.
const remember = (offers, key, agreement) => {
  offers.delete(key);
  offers.set(key, agreement);
  if (offers.size > MAX_AGREEMENTS) offers.delete(offers.keys().next().value);
  return agreement;
};

// The keys of an offer a connection's table takes, as the offer's indices —
// and, in `tally`, what was not taken for a reason worth a line: a key this
// host types by ANOTHER schema (`stale`: the client's contract is of
// another build) and one whose schema the codec could not compile.
const take = (codec, router, table, carrier, offer, count, tally) => {
  const accepted = [];
  for (let i = 0; i < count; i++) {
    const entry = offer[i];
    if (!Array.isArray(entry) || typeof entry[0] !== 'string' || typeof entry[1] !== 'string') continue;
    const found = router.payloadSource(entry[0]);
    if (found === null || !found.enabled || found.codec.carriers[carrier] === false) continue;
    const compiled = codec.compile(found.source);
    if (compiled === null) {
      if (tally.uncompiled++ === 0) tally.source = found.source;
      tally.key ??= entry[0];
      continue;
    }
    if (compiled.id !== entry[1]) {
      if (tally.stale++ === 0) tally.staleKey = entry[0];
      continue;
    }
    if (table.form === 'binary' && compiled.toBinary === null) continue;
    table.offer(entry[0], compiled);
    table.agree(entry[0]);
    accepted.push(i);
  }
  return accepted;
};

const newTally = () => ({ stale: 0, staleKey: null, uncompiled: 0, key: null, source: null });

// What an offer came to, where somebody reads it: every agreement at debug,
// and — aloud once in a while on a host — a client whose schemas are of
// another build (its payloads travel as JSON until it is deployed again)
// and a schema this host's codec cannot compile at all, with its reason.
const say = (client, codec, offered, taken, tally, shared) => {
  const { log } = client;
  if (log === undefined || log === null) return;
  if (log.debugEnabled) {
    log.debug({ event: 'payloads.agreed', offered, taken, stale: tally.stale, shared });
  }
  if (tally.stale > 0) {
    log[levelFor(client, 'payloads.stale')]({ event: 'payloads.stale', stale: tally.stale, key: clip(tally.staleKey) });
  }
  if (tally.uncompiled > 0) {
    const reason = typeof codec.why === 'function' ? codec.why(tally.source) : null;
    const entry = { event: 'payloads.uncompiled', count: tally.uncompiled, key: clip(tally.key) };
    if (reason instanceof Error) entry.err = reason;
    else if (reason !== null) entry.reason = reason;
    log[levelFor(client, 'payloads.uncompiled')](entry);
  }
};

const agreePayloads = (codec, router, client, offer) => {
  const connection = client.codec ?? null;
  let table = connection === null ? null : (connection.payloads ?? null);
  if (codec === null || table === null || !Array.isArray(offer)) return NOTHING;
  // A request/response carrier has no connection to agree anything over.
  if (table.stateless === true) return NOTHING;
  const carrier = CARRIER_OF[client.transportKind] ?? null;
  if (carrier === null) return NOTHING;
  const count = offer.length < MAX_OFFER ? offer.length : MAX_OFFER;
  if (count < offer.length) {
    client.log?.debug?.({ event: 'payloads.capped', offered: offer.length, read: MAX_OFFER });
  }
  // A connection's first offer is its application's: shared by whoever
  // makes the same one. A later one — a unit it loaded since — is taken
  // into a table of the connection's own.
  const shareable = table.size === 0 && table.sealed === false && typeof table.seal === 'function';
  if (!shareable) {
    if (table.sealed === true) {
      table = table.fork();
      connection.payloads = table;
    }
    const tally = newTally();
    const accepted = take(codec, router, table, carrier, offer, count, tally);
    say(client, codec, count, accepted.length, tally, false);
    return accepted;
  }
  const offers = agreementsOf(codec, router);
  const text = JSON.stringify(count === offer.length ? offer : offer.slice(0, count));
  const key = `${carrier}/${table.form}/${text}`;
  const made = offers.get(key);
  if (made !== undefined) {
    connection.payloads = made.table;
    say(client, codec, count, made.accepted.length, made.tally, true);
    return remember(offers, key, made).accepted;
  }
  const tally = newTally();
  const accepted = Object.freeze(take(codec, router, table, carrier, offer, count, tally));
  say(client, codec, count, accepted.length, tally, false);
  // Kept where it named a payload of this router — taken, or typed here by
  // another schema: a fleet of clients whose contract is of another build
  // makes that offer on every connection. An offer of nothing this router
  // knows, or one past an ordinary size, stays the connection's own.
  const known = accepted.length > 0 || tally.stale > 0;
  if (!known || text.length > MAX_OFFER_TEXT) return accepted;
  return remember(offers, key, { table: table.seal(), accepted, tally }).accepted;
};

/**
 * Whether `client`'s connection types any payload: what a caller asks
 * before it builds a key, so a JSON connection pays one read and no string.
 */
const types = (client) => {
  const table = client.codec?.payloads;
  return table !== undefined && table !== null && table.size > 0;
};

// A value its schema does not describe is no reason to fail what holds it,
// nor to fail it for the peers that agreed on the schema alone — a JSON
// peer of the same procedure is answered: that ONE payload leaves untyped,
// as JSON, which every end reads beside the typed ones (the packet's tag
// says which it is). The line names the key, once in a while per key: a
// handler that answers what its schema does not describe is this side's to
// fix. `target`: whoever's log and host the line is said on.
const writeTyped = (target, table, key, value) => {
  try {
    return table.write(key, value);
  } catch (error) {
    const level = levelFor(target, `payload.untyped ${key}`);
    target.log?.[level]?.({ event: 'payload.untyped', key: clip(key), err: error });
    return null;
  }
};

/**
 * A typed payload in the wire of `key`, on `client`'s connection — or null:
 * none is agreed, or the value does not fit the schema and leaves as JSON.
 */
const typedPayload = (client, key, value) => {
  const table = client.codec?.payloads;
  if (table === undefined || table === null || table.size === 0) return null;
  return writeTyped(client, table, key, value);
};

// What the peer will read of a typed payload, or null where it could not:
// a schema writes some values it does not describe — a result a hook gave
// another shape — into a wire its reader then refuses.
const readBack = (client, key, wire) => {
  try {
    return { value: client.codec.payloads.read(key, wire) };
  } catch (error) {
    const level = levelFor(client, `payload.untyped ${key}`);
    client.log?.[level]?.({ event: 'payload.untyped', key: clip(key), err: error });
    return null;
  }
};

/**
 * What the Serialization stage hands on for a payload its connection types
 * (server-transport.js says the shape) — the one place that shape is made —
 * or null. `hooked`: an onSend hook is handed the JSON of what the peer
 * will read, the schema's projection and nothing beside it. `shaped`: a
 * hook may have replaced the value, so what was written is read back
 * before it is trusted.
 */
const typedData = (client, key, value, field = 'data', hooked = false, shaped = false) => {
  const typed = typedPayload(client, key, value);
  if (typed === null) return null;
  let payload = undefined;
  if (hooked || shaped) {
    const read = readBack(client, key, typed);
    if (read === null) return null;
    if (hooked) payload = JSON.stringify(read.value);
  }
  return { field, payload, projected: true, typed };
};

/**
 * A feed's value or an event's data as `client`'s connection carries it:
 * by the schema both ends agreed on for `key`, else through its serializer
 * — or null, left for the packet to be written whole. `key` is null where
 * the caller built none (`types` said the connection types nothing).
 */
const dataPayload = (client, key, serialize, data, what, hooked = false, shaped = false) => {
  if (key !== null) {
    const typed = typedData(client, key, data, 'data', hooked, shaped);
    if (typed !== null) return typed;
  }
  return serialize === null ? null : serializedData(client, serialize, data, what);
};

/**
 * A payload that holds bytes its connection carries as such: the frame of
 * its whole packet — a negotiated codec writes the header of its own — or
 * null for any other. The walk is made once per answer.
 */
const framedPayload = (client, packet, field) => {
  const { codec } = client;
  if (!client.attachments || !framesBytes(codec) || !hasBytes(packet[field])) return null;
  const frame = codec === null ? encodeAttachments(packet) : codec.encode(packet, null, true);
  return { field, payload: frame, projected: false };
};

/**
 * A payload nothing serialized, written for an onSend hook: a frame, its
 * JSON — or nothing, for a payload that is not there.
 */
const plainPayload = (client, packet, field) => {
  const value = packet[field];
  if (value === undefined) return { field, payload: undefined, projected: false };
  return framedPayload(client, packet, field) ?? { field, payload: JSON.stringify(value), projected: false };
};

module.exports = {
  CARRIER_OF,
  agreePayloads,
  types,
  writeTyped,
  typedPayload,
  typedData,
  dataPayload,
  framedPayload,
  plainPayload,
};
