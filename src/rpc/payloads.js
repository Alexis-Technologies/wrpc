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

/** A typed payload in the wire of `key`, on `client`'s connection, or null where none is agreed. */
const typedPayload = (client, key, value) => {
  const table = client.codec?.payloads;
  if (table === undefined || table === null || table.size === 0) return null;
  return table.write(key, value);
};

module.exports = { CARRIER_OF, agreePayloads, typedPayload };
