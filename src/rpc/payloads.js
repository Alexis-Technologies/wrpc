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
const { serializedData } = require('./server-transport.js');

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

const agreePayloads = (codec, router, client, offer) => {
  const accepted = [];
  const table = client.codec?.payloads ?? null;
  if (codec === null || table === null || table === undefined || !Array.isArray(offer)) return accepted;
  const carrier = CARRIER_OF[client.transportKind] ?? null;
  if (carrier === null) return accepted;
  const count = offer.length < MAX_OFFER ? offer.length : MAX_OFFER;
  for (let i = 0; i < count; i++) {
    const entry = offer[i];
    if (!Array.isArray(entry) || typeof entry[0] !== 'string' || typeof entry[1] !== 'string') continue;
    const found = router.payloadSource(entry[0]);
    if (found === null || !found.enabled || found.codec.carriers[carrier] === false) continue;
    const compiled = codec.compile(found.source);
    if (compiled === null || compiled.id !== entry[1]) continue;
    if (table.form === 'binary' && compiled.toBinary === null) continue;
    table.offer(entry[0], compiled);
    table.agree(entry[0]);
    accepted.push(i);
  }
  return accepted;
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

/**
 * What the Serialization stage hands on for a payload its connection types
 * (server-transport.js says the shape) — the one place that shape is made —
 * or null. `payload`: the JSON an onSend hook is handed beside it.
 */
const typedData = (client, key, value, field = 'data', payload = undefined) => {
  const typed = typedPayload(client, key, value);
  return typed === null ? null : { field, payload, projected: true, typed };
};

/**
 * A feed's value or an event's data as `client`'s connection carries it:
 * by the schema both ends agreed on for `key`, else through its serializer
 * — or null, left for the packet to be written whole. `key` is null where
 * the caller built none (`types` said the connection types nothing).
 */
const dataPayload = (client, key, serialize, data, what) => {
  if (key !== null) {
    const typed = typedData(client, key, data);
    if (typed !== null) return typed;
  }
  return serialize === null ? null : serializedData(client, serialize, data, what);
};

module.exports = { CARRIER_OF, agreePayloads, types, writeTyped, typedPayload, typedData, dataPayload };
