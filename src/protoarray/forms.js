'use strict';

// The two forms of the protoarray packet codec over one envelope version:
// what a connection that negotiated `pa.t.<id>` or `pa.b.<id>` writes and
// reads (protocol.md#packet-codecs).
//
// TEXT — a packet is the envelope's positional array, JSON: `[tag, …fields]`,
// a batch an array of them (`[[2,"a",1],[2,"b",2]]` — a packet starts with
// its tag, a number). Its payload rides its `json` slot; a payload the
// Serialization stage already wrote (a serializer's JSON) is spliced in as
// it is, never parsed and written again.
//
// BINARY — a framed message of kind 7:
//
//   0x00 0x07  uvar count  message…        count 0: one packet; n: a batch of n
//   message:   uvar envLen  envelope  uvar payloadLen+1  payload
//
// The envelope is protoarray's binary wire of the packet without its
// payload; the payload follows as its JSON in UTF-8 (0 for none) — where
// a writer without protoarray 3.1's `strings: 'utf8'` writes a string past
// 21 characters as UTF-16, which would double every JSON payload — or as
// the bytes of its own schema when typed.
//
// Text that is plain JSON — a packet object, or a batch of them — is read
// as it is: what a peer wrote before the codec was agreed on.
//
// Either form carries bytes in a packet as an attachments frame (kind 1)
// whose header holds the TEXT wire, and the payload of a kind that has one
// (`call`, `subscribe`, `callback`, `event`, `data`) arrives as `null` when
// it was left out: the text wire cannot tell the two apart, and the binary
// form does as the text one. Any other field the wire leaves out arrives
// undefined, as JSON would have left it.

const { hasBytes, encodeAttachments, decodeAttachments } = require('../attachments.js');
const { FRAME_MARK, FRAME_ATTACHMENTS, FRAME_PROTOARRAY, TYPED_IN, TYPED_OUT, RAW_IN } = require('../wire.js');
const { skipSpace, skipValue, readRaw } = require('../raw.js');

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

// The type of a body either form wrote; on HTTP it names the token too
// (`; codec=pa.t.<id>`).
const TEXT_TYPE = 'application/x-protoarray';
const BINARY_TYPE = 'application/x-protoarray';
// The second tag of a kind with a payload: the payload is typed.
const TYPED = '~';
const TILDE = 126;

// The payload of each kind that has one, by name.
const PAYLOAD_FIELD = {
  __proto__: null,
  call: 'args',
  subscribe: 'args',
  callback: 'result',
  event: 'data',
  data: 'data',
};
const PAYLOAD_KEYS = new Set(['args', 'result', 'data']);

const malformed = (what) => new TypeError(`protoarray: ${what}`);

// Where each kind's payload sits in its text wire, read off the envelope's
// own snapshot (1 + its position in the branch: the tag comes first). The
// envelope only ever appends, so version 1 decides it for every version.
// And by its tag — a kind's, then its typed one — where a packet is read
// without its payload.
const payloadIndex = (snapshot) => {
  const index = { __proto__: null, tags: [] };
  const { union } = snapshot.entities[snapshot.root].type;
  for (let i = 0; i < union.length; i++) {
    const fields = Object.keys(union[i].schema);
    const kinds = union[i].schema.type.enum;
    for (let j = 0; j < kinds.length; j++) {
      const field = PAYLOAD_FIELD[kinds[j]];
      if (field !== undefined) index[kinds[j]] = fields.indexOf(field);
      const kind = kinds[j].endsWith(TYPED) ? kinds[j].slice(0, -1) : kinds[j];
      index.tags.push(PAYLOAD_FIELD[kind] === undefined ? undefined : fields.indexOf(PAYLOAD_FIELD[kind]));
    }
  }
  return index;
};

// A decoded packet as the dispatcher expects one: the typed tag named, a
// field the wire left out undefined — a null `auth` or `timeout` would be a
// value there — and a payload left out null.
const settle = (packet) => {
  const { type } = packet;
  if (type.charCodeAt(type.length - 1) === TILDE) {
    packet.type = type.slice(0, -1);
    // Its payload stays the wire of its schema: whoever knows which schema
    // reads it (the connection's table — a key it never agreed on is a
    // 400 there), after the checks a call goes through.
    packet[TYPED_IN] = true;
  }
  for (const key in packet) {
    if (packet[key] === null && !PAYLOAD_KEYS.has(key)) packet[key] = undefined;
  }
  return packet;
};

// The payload of an outbound packet in the wire of its schema, where the
// Serialization stage (`serialized.typed`) or the client (`TYPED_OUT` on the
// packet) wrote one — or null.
const typedOf = (packet, serialized) => {
  if (serialized !== null && serialized !== undefined && serialized.typed !== undefined) return serialized.typed;
  return packet[TYPED_OUT] ?? null;
};

// The elements of a JSON list as text, or null for a text that is none.
const elementsOf = (text) => {
  let pos = skipSpace(text, 0);
  if (text[pos] !== '[') return null;
  const items = [];
  pos = skipSpace(text, pos + 1);
  while (text[pos] !== ']') {
    const stop = skipValue(text, pos);
    if (stop < 0) return null;
    items.push(text.slice(pos, stop));
    pos = skipSpace(text, stop);
    if (text[pos] === ',') {
      pos = skipSpace(text, pos + 1);
      if (text[pos] === ']') return null;
    } else if (text[pos] !== ']') return null;
  }
  return items;
};

const uvarSize = (value) => {
  let size = 1;
  while (value >= 128) {
    value = Math.floor(value / 128);
    size++;
  }
  return size;
};

const writeUvar = (bytes, pos, value) => {
  while (value >= 128) {
    bytes[pos++] = (value % 128) | 128;
    value = Math.floor(value / 128);
  }
  bytes[pos++] = value;
  return pos;
};

// Five bytes at most: a length past 2^35 is no length of a message.
const readUvar = (bytes, reader) => {
  let value = 0;
  let scale = 1;
  for (let i = 0; i < 5; i++) {
    const byte = bytes[reader.pos++];
    if (byte === undefined) throw malformed('truncated length');
    value += (byte & 127) * scale;
    if (byte < 128) return value;
    scale *= 128;
  }
  throw malformed('length past five bytes');
};

/**
 * The codec of one token — one envelope version in one form — which every
 * connection that agreed on it shares: it holds nothing of a connection
 * (the payload table is the connection's own, beside it — `connectionOf`).
 * `text` and `binary` are that version's envelope codecs (protoarray
 * Schemas, or the built-in standalone ones): `{ encode, decode, stringify }`
 * and `{ toBinary, fromBinary }`. Made per connection, its fifteen closures
 * were 2.2 KiB of every connection — and of every HTTP request.
 */
const openForm = ({ token, form, text, binary, index }) => {
  const fromWire = (wire) => {
    if (!Array.isArray(wire)) throw malformed('a packet is an array');
    return settle(text.decode(wire));
  };
  // The header of an attachments frame: the text wire of the packet, or of
  // each packet of a batch.
  const toWire = (value) => {
    if (!Array.isArray(value)) return text.encode(value);
    const wire = [];
    for (let i = 0; i < value.length; i++) wire.push(text.encode(value[i]));
    return wire;
  };
  const fromHeader = (wire) => {
    if (!Array.isArray(wire) || wire.length === 0 || !Array.isArray(wire[0])) return fromWire(wire);
    const batch = [];
    for (let i = 0; i < wire.length; i++) batch.push(fromWire(wire[i]));
    return batch;
  };

  // The text of one packet: its payload as the Serialization stage wrote
  // it — a typed payload's wire, a serializer's JSON — spliced into the
  // envelope where there is one.
  const textOf = (packet, serialized) => {
    const raw = serialized === null || serialized === undefined ? undefined : serialized.payload;
    const typed = typedOf(packet, serialized);
    if (typed === null && typeof raw !== 'string') return text.stringify(packet);
    const wire = text.encode(packet);
    if (typed !== null) wire[0]++;
    const at = index[packet.type];
    let out = '[';
    const length = wire.length > at ? wire.length : at + 1;
    for (let i = 0; i < length; i++) {
      if (i > 0) out += ',';
      if (i === at) out += typed === null ? raw : JSON.stringify(typed);
      else out += i < wire.length ? JSON.stringify(wire[i]) : 'null';
    }
    return `${out}]`;
  };

  // A JSON packet — an object, or a batch of them — is read as itself: on
  // HTTP the answer to a request that left before the codec was agreed on
  // is JSON, and so is a refusal no codec wrote. A packet of the codec is an
  // array that starts with its tag, a batch an array of such arrays.
  const decodeText = (value) => {
    let wire = null;
    try {
      wire = JSON.parse(value);
    } catch {
      throw malformed('not JSON');
    }
    if (wire === null || typeof wire !== 'object') throw malformed('a packet is an array');
    if (!Array.isArray(wire) || wire.length === 0) return wire;
    const first = wire[0];
    if (!Array.isArray(first)) return first !== null && typeof first === 'object' ? wire : fromWire(wire);
    const batch = [];
    for (let i = 0; i < wire.length; i++) batch.push(fromWire(wire[i]));
    return batch;
  };

  // The same with the payload left as the text it came in, under RAW_IN
  // (src/raw.js): what a host with a preParsing hook reads, and what is left
  // of a message whose payload alone is broken. A slot the wire left out
  // and a null one are the same here, so either is no payload.
  const rawPacket = (message) => {
    const items = elementsOf(message);
    if (items === null) throw malformed('a packet is an array');
    const at = index.tags[items[0]];
    const raw = at === undefined || at >= items.length ? 'null' : items[at];
    if (raw !== 'null') items[at] = 'null';
    const packet = fromWire(JSON.parse(`[${items.join(',')}]`));
    packet[RAW_IN] = raw === 'null' ? null : raw;
    return packet;
  };
  const decodeRaw = (message) => {
    const items = elementsOf(message);
    if (items === null || items.length === 0 || items[0][0] === '{') {
      const packet = readRaw(message);
      if (packet === undefined) throw malformed('not JSON');
      return packet;
    }
    if (items[0][0] !== '[') return rawPacket(message);
    const batch = [];
    for (let i = 0; i < items.length; i++) batch.push(rawPacket(items[i]));
    return batch;
  };

  // The binary message of one packet: its envelope, then its payload.
  const messageOf = (packet, serialized) => {
    const envelope = binary.toBinary(packet);
    const field = PAYLOAD_FIELD[packet.type];
    let payload = null;
    if (field !== undefined) {
      const raw = serialized === null || serialized === undefined ? undefined : serialized.payload;
      const typed = typedOf(packet, serialized);
      if (typed !== null) {
        envelope[0]++;
        payload = typed;
      } else if (typeof raw === 'string') payload = encoder.encode(raw);
      else if (packet[field] !== undefined) payload = encoder.encode(JSON.stringify(packet[field]));
    }
    return { envelope, payload };
  };

  const frameOf = (messages, batch) => {
    let size = 2 + uvarSize(batch ? messages.length : 0);
    for (let i = 0; i < messages.length; i++) {
      const { envelope, payload } = messages[i];
      size += uvarSize(envelope.length) + envelope.length;
      size += payload === null ? 1 : uvarSize(payload.length + 1) + payload.length;
    }
    const frame = new Uint8Array(size);
    frame[0] = FRAME_MARK;
    frame[1] = FRAME_PROTOARRAY;
    let pos = writeUvar(frame, 2, batch ? messages.length : 0);
    for (let i = 0; i < messages.length; i++) {
      const { envelope, payload } = messages[i];
      pos = writeUvar(frame, pos, envelope.length);
      frame.set(envelope, pos);
      pos += envelope.length;
      if (payload === null) {
        frame[pos++] = 0;
        continue;
      }
      pos = writeUvar(frame, pos, payload.length + 1);
      frame.set(payload, pos);
      pos += payload.length;
    }
    return frame;
  };

  const readMessage = (bytes, reader, raw) => {
    const length = readUvar(bytes, reader);
    const end = reader.pos + length;
    if (end > bytes.length) throw malformed('envelope past the end of the frame');
    const packet = binary.fromBinary(bytes.subarray(reader.pos, end));
    reader.pos = end;
    const head = readUvar(bytes, reader);
    const { type } = packet;
    const kind = type.charCodeAt(type.length - 1) === TILDE ? type.slice(0, -1) : type;
    const field = PAYLOAD_FIELD[kind];
    if (head === 0) {
      if (field !== undefined) packet[field] = null;
      if (raw) packet[RAW_IN] = null;
      return settle(packet);
    }
    if (field === undefined) throw malformed(`a payload on a ${kind}`);
    const stop = reader.pos + head - 1;
    if (stop > bytes.length) throw malformed('payload past the end of the frame');
    const body = bytes.subarray(reader.pos, stop);
    reader.pos = stop;
    if (kind !== type) {
      // Typed: the payload table reads its bytes once the tag is named.
      packet[field] = body;
      if (raw) packet[RAW_IN] = body;
      return settle(packet);
    }
    if (raw) {
      packet[field] = null;
      packet[RAW_IN] = decoder.decode(body);
      return settle(packet);
    }
    let value = null;
    try {
      value = JSON.parse(decoder.decode(body));
    } catch {
      throw malformed('payload is not JSON');
    }
    packet[field] = value;
    return settle(packet);
  };

  const decodeBinary = (bytes, raw) => {
    const reader = { pos: 2 };
    const count = readUvar(bytes, reader);
    let value = null;
    if (count === 0) value = readMessage(bytes, reader, raw);
    else {
      // Every message is two bytes at least: a count past that is a lie.
      if (count > bytes.length) throw malformed('batch count past the frame');
      value = [];
      for (let i = 0; i < count; i++) value.push(readMessage(bytes, reader, raw));
    }
    if (reader.pos !== bytes.length) throw malformed('bytes past the last packet');
    return value;
  };

  const encodeText = (value, serialized) => {
    if (!Array.isArray(value)) return textOf(value, serialized);
    let out = '[';
    for (let i = 0; i < value.length; i++) {
      if (i > 0) out += ',';
      out += textOf(value[i], serialized === null ? null : serialized[i]);
    }
    return `${out}]`;
  };

  const encodeBinary = (value, serialized) => {
    if (!Array.isArray(value)) return frameOf([messageOf(value, serialized)], false);
    const messages = [];
    for (let i = 0; i < value.length; i++) {
      messages.push(messageOf(value[i], serialized === null ? null : serialized[i]));
    }
    return frameOf(messages, true);
  };

  return Object.freeze({
    negotiated: true,
    token,
    form,
    contentType: form === 'text' ? TEXT_TYPE : BINARY_TYPE,
    /**
     * A packet or a batch as this connection writes it. `serialized`: what
     * the Serialization stage made of the payload (one per packet of a
     * batch), or null. `frames`: whether the connection carries bytes as an
     * attachments frame (revision 2) — a packet that holds some is then one,
     * its header in this codec's text wire.
     */
    encode(value, serialized = null, frames = false) {
      if (serialized !== null && !Array.isArray(value) && serialized.payload instanceof Uint8Array) {
        return serialized.payload;
      }
      if (frames && serialized === null && hasBytes(value)) return encodeAttachments(value, undefined, toWire);
      return form === 'text' ? encodeText(value, serialized) : encodeBinary(value, serialized);
    },
    /**
     * The packet or batch of a message; throws for one this codec did not
     * write. `raw`: each payload is left as it arrived (RAW_IN) — the bytes
     * an attachments frame carries aside, which are read with it.
     */
    decode(data, raw = false) {
      const read = raw ? decodeRaw : decodeText;
      if (typeof data === 'string') return read(data);
      if (data.length >= 2 && data[0] === FRAME_MARK) {
        if (data[1] === FRAME_ATTACHMENTS) return decodeAttachments(data, undefined, fromHeader);
        if (data[1] === FRAME_PROTOARRAY && form === 'binary') return decodeBinary(data, raw);
        throw malformed(`a framed message of kind ${data[1]}`);
      }
      return read(decoder.decode(data));
    },
  });
};

/**
 * One connection's codec: the form its token's connections share, and the
 * payload table that is its own (src/protoarray/payloads.js).
 */
const connectionOf = (shared, payloads) => ({
  negotiated: true,
  token: shared.token,
  form: shared.form,
  contentType: shared.contentType,
  payloads,
  encode: shared.encode,
  decode: shared.decode,
});

module.exports = { TEXT_TYPE, BINARY_TYPE, TYPED, PAYLOAD_FIELD, payloadIndex, openForm, connectionOf };
