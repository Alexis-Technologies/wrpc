'use strict';

// The wire names of the connection-metadata carriers, in ONE place. The
// server parsers (rpc/meta, rpc/handshake), the client emitter (client/core),
// the ws handshake builders (client/wsHandshake*), the two subprotocol
// negotiators (websocket/server, adapters/uws), the CORS allowlist
// (transport) and the auth strategies (auth) all speak them — and a spelling
// change used to be a multi-file grep with nothing to catch a miss.
// Zero-require beyond sse/constants.js (itself import-free) and
// browser-safe by construction: esbuild inlines these strings, so pulling
// this file into a budgeted entry costs nothing.

const { CHANNEL_HEADER } = require('./sse/constants.js');

// The connect-URL query parameters carrying the declared bags on a browser
// WebSocket, whose constructor cannot set real headers: the headers bag and
// the connection-phase meta bag, each one percent-encoded JSON value.
const HEADERS_PARAM = 'wrpc_h';
const META_PARAM = 'wrpc_meta';

// The protocol revisions a wrpc client OFFERS as WebSocket subprotocols —
// newest first — and the server selects from (protocol.md#versioning).
// Revision 1 is what 1.0 speaks. Revision 2 adds the framed messages below
// (a packet whose bytes travel as bytes), and a frame is sent only on a
// connection that negotiated it: a 1.0 peer offers or selects `wrpc.v1`
// and is spoken to as 1.0 was.
const WRPC_V1 = 'wrpc.v1';
const WRPC_V2 = 'wrpc.v2';

// The same two bags, and the Bearer credential, as subprotocol OFFERS:
// Sec-WebSocket-Protocol is the one handshake header a page controls, so on
// a browser WebSocket the bags ride it instead of the URL — base64url JSON
// without padding, because an offer is an RFC 7230 token. Carrier tokens are
// read, never selected: the negotiators drop them from the offer before an
// application sees it, and refuse to echo one (a credential would come back
// in the response headers).
const HEADERS_PROTOCOL = 'wrpc.h.';
const META_PROTOCOL = 'wrpc.m.';
const BEARER_PROTOCOL = 'wrpc.bearer.';
const CARRIER_PROTOCOL = /^wrpc\.(?:h|m|bearer)\./;

// The canonical single meta header (percent-encoded JSON, type-faithful,
// one CORS entry) and the per-key x-amz-meta-style prefix spelling (string
// values, hand-typeable, one CORS entry per key).
const META_HEADER = 'x-wrpc-meta';
const META_PREFIX = 'x-wrpc-meta-';

// A binary WebSocket frame whose first byte is 0 is not a stream chunk (a
// chunk's first byte is its id length, at least 1) but a FRAMED MESSAGE,
// its second byte the kind: a packet or a chunk compressed with the codec
// negotiated on ping/pong (protocol.md#binary-chunks), or a packet whose
// byte values travel as binary attachments (src/attachments.js). Kind 2
// stays reserved.
const FRAME_MARK = 0;
const FRAME_ATTACHMENTS = 1;
const FRAME_PACKET_COMPRESSED = 3;
const FRAME_CHUNK_COMPRESSED = 4;
// Session encryption (@alexify/wrpc/encryption): a Noise handshake message,
// then every message of the connection sealed — the framed kinds above, the
// text packets and the stream chunks all travel INSIDE a kind-6 frame, so
// nothing of the connection is left outside it. A client announces the mode
// with `wrpc_e=1` in the connect URL: the server may be the first to send
// (an onConnect hook, a broadcast), so it has to know before any frame.
const FRAME_HANDSHAKE = 5;
const FRAME_SEALED = 6;
const ENCRYPTION_PARAM = 'wrpc_e';
// The binary form of the protoarray packet codec (@alexify/wrpc/protoarray):
// a packet, or a batch, written by the envelope the connection negotiated —
// sent only to a peer that selected that form (protocol.md#packet-codecs).
const FRAME_PROTOARRAY = 7;
// The prefix of a codec's tokens wherever a carrier offers one as a
// WebSocket subprotocol (`wrpc.pa.t.<id>`): selected by a server whose own
// codec reads it, hidden from an application's `protocols` and
// `handleProtocols` otherwise.
const CODEC_PROTOCOL = 'wrpc.';
const CODEC_TOKEN = /^wrpc\.pa\./;
// On HTTP: the tokens a server speaks, on every response (exposed to script
// on another origin, like `wrpc-version`), and the type of a body a codec
// wrote — the token it was written with in its `codec` parameter.
const CODEC_HEADER = 'wrpc-codec';
// On SSE: the tokens a client offers, in the query of its event stream (an
// EventSource-style GET sets no header a server could select from).
const CODEC_PARAM = 'wrpc_codec';
const CODEC_TYPE = 'application/x-protoarray';
// A typed payload (protocol.md#typed-payloads): what a decoded packet says
// of a payload it carries in the wire of its schema — read later, by whoever
// knows which schema — and where an outbound packet carries its payload
// already written in the connection's form. Symbols, so JSON never sees them.
const TYPED_IN = Symbol.for('alexify.wrpc.typed');
const TYPED_OUT = Symbol.for('alexify.wrpc.typedPayload');
// A payload its packet left as it arrived (src/raw.js): its text — or its
// bytes, typed in a binary form — or null for a packet without one. Read by
// whoever runs the Parsing stage.
const RAW_IN = Symbol.for('alexify.wrpc.raw');
// The event a server sends a connection it took out of rooms a call joined
// for an identity that is over (`Context#join`): `{ rooms, code, reason }`
// (protocol.md#rooms-left). An older client takes it for an event of a unit
// it never loaded.
const ROOMS_LEFT = 'system/rooms-left';

module.exports = {
  CHANNEL_HEADER,
  HEADERS_PARAM,
  META_PARAM,
  WRPC_V1,
  WRPC_V2,
  HEADERS_PROTOCOL,
  META_PROTOCOL,
  BEARER_PROTOCOL,
  CARRIER_PROTOCOL,
  META_HEADER,
  META_PREFIX,
  FRAME_MARK,
  FRAME_ATTACHMENTS,
  FRAME_PACKET_COMPRESSED,
  FRAME_CHUNK_COMPRESSED,
  FRAME_HANDSHAKE,
  FRAME_SEALED,
  ENCRYPTION_PARAM,
  FRAME_PROTOARRAY,
  CODEC_PROTOCOL,
  CODEC_TOKEN,
  CODEC_HEADER,
  CODEC_PARAM,
  CODEC_TYPE,
  TYPED_IN,
  TYPED_OUT,
  RAW_IN,
  ROOMS_LEFT,
};
