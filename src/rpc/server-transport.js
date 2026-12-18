'use strict';

// The base every server-side transport extends: the outbound half of a
// connection as the dispatcher and Client see it — send(obj) → write(text),
// error(code) → a callback packet, and the 'close'/'drain' events a
// persistent one emits. On its own file so a transport that lives in a
// browser bundle (the WebRTC peer half) does not drag the HTTP and
// WebSocket transports, cookies and CORS in with it; src/transport.js
// re-exports it, so nothing else changed its require path.

const { Emitter } = require('../utils.js');
const { wireError } = require('./errors.js');
const { hasBytes, encodeAttachments, decodeAttachments } = require('../attachments.js');
const { WrpcError } = require('../errors.js');

// The shape of a transport a host can attach by itself — persistent
// (`connection` set) and announcing inbound traffic as 'packet' (text) and
// 'chunk' (bytes) events. What PeerHost.attach and RpcServer.attach both
// check; structural, so a transport need not extend ServerTransport.
// What a Client calls on its transport — write/send/error and close — and
// what the core listens on: on/once/off. Checked whole, so a transport
// missing send() or error() is refused at attach, not at the first packet
// that needed it.
const hasTransportShape = (transport) =>
  typeof transport === 'object' &&
  transport !== null &&
  typeof transport.write === 'function' &&
  typeof transport.send === 'function' &&
  typeof transport.error === 'function' &&
  typeof transport.close === 'function' &&
  typeof transport.on === 'function' &&
  typeof transport.once === 'function' &&
  typeof transport.off === 'function';

const isInboundTransport = (transport) => hasTransportShape(transport) && Boolean(transport.connection);

// What the Serialization stage made of a packet's payload — the `result`
// of a call's answer, the `data` of a feed's value or of an event:
// `{ field, payload, projected }`. `payload` is that field's JSON text, or
// the attachments frame of the WHOLE packet when the payload holds bytes —
// or undefined, left for the packet to be written whole (JSON.stringify,
// a codec) where it leaves; `projected` says it is not JSON.stringify of
// the packet's own field — a serializer wrote it, or an onSend hook
// replaced it — so a codec that encodes objects is handed the field it
// says, not the one the packet holds.

// The packet as text around a payload already written: the envelope is
// assembled, the payload spliced in as it is. A callback is the common
// case and is written by hand (bench/serialize-callback.js).
const spliced = (packet, field, payload) => {
  if (field === 'result') return `{"type":"callback","id":${JSON.stringify(packet.id)},"result":${payload}}`;
  let head = '{';
  for (const key in packet) {
    if (key === field || packet[key] === undefined) continue;
    head += `${JSON.stringify(key)}:${JSON.stringify(packet[key])},`;
  }
  return `${head}${JSON.stringify(field)}:${payload}}`;
};

const frameOf = (packet, serialized) => {
  const { payload } = serialized;
  if (typeof payload === 'string') return spliced(packet, serialized.field, payload);
  if (payload === undefined) return JSON.stringify(packet);
  return payload;
};

// The packet a codec that encodes objects is handed: the one it holds, or
// — where the payload was projected — the payload's own value.
const reshaped = (packet, serialized) => {
  if (serialized === null || !serialized.projected) return packet;
  const { payload } = serialized;
  if (typeof payload === 'string') return { ...packet, [serialized.field]: JSON.parse(payload) };
  return payload === undefined ? packet : decodeAttachments(payload);
};

// Whether a connection's codec leaves a packet's bytes to an attachments
// frame: none does, and so does a negotiated one (in its own wire); a
// static codec owns the bytes.
const framesBytes = (codec) => codec === null || codec.negotiated === true;

// What an onSend hook reads of the answer it is handed the payload of:
// which answer it is, frozen — and not its result. The payload IS the
// result, already written, so a hook that changed `packet.result` changed
// nothing that leaves; without the field, a 3.x hook that redacts in place
// throws instead of going quiet while the secret is sent.
const answerHead = (id) => Object.freeze({ type: 'callback', id });

// A serializer's word is the payload's text. Anything else — nothing at
// all, an object, a promise — is refused: left unwritten the packet was
// stringified whole, the projection skipped with it, and an object handed
// to a transport as a frame left an HTTP call unanswered.
const written = (serialize, value, what) => {
  const payload = serialize(value);
  if (typeof payload === 'string') return payload;
  throw new WrpcError(`The serializer of ${what} answered no string`, { code: 500 });
};

// A feed's value or an event's data through its serializer: the payload
// spliced into its packet where it leaves. Bytes cannot pass a serializer —
// it would have to skip them, and the projection with them — so they are a
// 500 that names the way out. `target`: whatever says how the connection
// carries bytes (a Client, a transport).
const serializedData = (target, serialize, data, what) => {
  if (data === undefined) return null;
  if (target.attachments !== false && framesBytes(target.codec ?? null) && hasBytes(data)) {
    throw new WrpcError(`${what} that holds bytes cannot go through a serializer: set serializer: false on it`, {
      code: 500,
      expose: true,
    });
  }
  return { field: 'data', payload: written(serialize, data, what.toLowerCase()), projected: true };
};

// A packet as one frame: the codec's, the Serialization stage's payload
// spliced into its envelope, an attachments frame when it holds bytes the
// connection may carry as such, JSON otherwise.
const packetText = (transport, packet, serialized = null) => {
  const { codec } = transport;
  if (codec) {
    // A negotiated codec splices the payload itself, and frames bytes.
    if (codec.negotiated === true) return codec.encode(packet, serialized, transport.attachments !== false);
    return codec.encode(reshaped(packet, serialized));
  }
  if (serialized !== null) return frameOf(packet, serialized);
  if (transport.attachments !== false && hasBytes(packet)) return encodeAttachments(packet);
  return JSON.stringify(packet);
};

class ServerTransport extends Emitter {
  // Which wire this is, for log entries and metric attributes. Subclasses
  // override it; the base value covers a transport nobody labelled.
  kind = 'unknown';
  // The packet codec and whether a packet with bytes leaves as a frame:
  // read on every send, and set by whoever attaches the transport (the
  // core, a peer host, setRevision). Declared here so every transport has
  // both from birth — they were added later to some, and the send path saw
  // two shapes.
  codec = null;
  attachments = true;

  constructor(source) {
    // No listener cap: transports are fan-out points — every backpressured
    // outbound stream on the connection parks a once('drain'|'close')
    // listener here, and the default cap of 10 would throw on the 11th
    // concurrently stalled stream.
    super({ maxListeners: Number.MAX_SAFE_INTEGER });
    this.source = source;
    // The protocol revision this connection speaks (protocol.md#versioning):
    // lowered to 1 — together with `attachments` — by whoever attaches a
    // transport a 1.0 peer is behind.
    this.revision = 2;
  }

  // A change of the revision once a client stands on this transport — a
  // port's first ping, a WebTransport peer's capabilities — goes through
  // here, `attachments` with it: whoever counts connections by revision
  // hears 'revision' with the one that was left.
  setRevision(revision) {
    const from = this.revision;
    this.revision = revision;
    this.attachments = revision === 2;
    if (from !== revision) this.emit('revision', from);
  }

  error(code = 500, { id = '', error = null } = {}) {
    const packet = { type: 'callback', id, error: wireError(code, error) };
    return this.send(packet, code);
  }

  // Returns the transport's backpressure signal (false = above the
  // high-water mark) so a producer — a subscription pump, a stream — can
  // wait for 'drain' instead of buffering without limit.
  //
  // `serialized` is what the Serialization stage made of the packet's
  // payload (see above): the packet stays an object for the overrides that
  // need one (batch collection, REST unwrapping), and the payload is not
  // written a second time.
  send(packet, code = 200, serialized = null) {
    return this.write(packetText(this, packet, serialized), code);
  }
}

module.exports = {
  hasTransportShape,
  isInboundTransport,
  frameOf,
  reshaped,
  framesBytes,
  answerHead,
  written,
  serializedData,
  packetText,
  ServerTransport,
};
