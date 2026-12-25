'use strict';

// The raw layer: a packet read WITHOUT its payload — the envelope parsed,
// the payload left as the text it arrived in — so a preParsing hook runs
// before the payload is parsed, and a packet whose payload is not JSON is
// still answered under its id.
//
// The bounds of the payload are found by a scan that knows strings and
// nesting and nothing else: what it cuts out is parsed by JSON.parse like
// the envelope around it, so the scan decides where a value ends, never
// what it is. A text it cannot place — a payload key twice, a key written
// with an escape, brackets that do not add up — is no packet of this layer:
// whoever asked parses the message whole, as before (bench/raw-slice.js).
//
// Browser-budgeted: the client's own hooks read answers through it.

const { RAW_IN } = require('./wire.js');

const QUOTE = 34;
const COMMA = 44;
const COLON = 58;
const BACKSLASH = 92;
const OPEN_LIST = 91;
const CLOSE_LIST = 93;
const OPEN_OBJECT = 123;
const CLOSE_OBJECT = 125;

// The fields a payload travels in, and the one of each kind of packet. An
// error is no payload: it is what the rest of its packet means, read with it.
const CUT = new Set(['args', 'data', 'result']);
const FIELD_OF = {
  __proto__: null,
  call: 'args',
  subscribe: 'args',
  event: 'data',
  data: 'data',
  callback: 'result',
};

const isSpace = (code) => code === 32 || code === 10 || code === 13 || code === 9;

const skipSpace = (text, from) => {
  let pos = from;
  while (isSpace(text.charCodeAt(pos))) pos++;
  return pos;
};

// Past the closing quote of the string that opens at `from`, or -1: a quote
// behind an odd run of backslashes is part of the string.
const skipString = (text, from) => {
  let at = from;
  for (;;) {
    at = text.indexOf('"', at + 1);
    if (at < 0) return -1;
    let back = at - 1;
    while (text.charCodeAt(back) === BACKSLASH) back--;
    if ((at - back) % 2 === 1) return at + 1;
  }
};

// Past the value that starts at `from`, or -1. Counted, not recursive: how
// deep it nests is the peer's word.
const skipValue = (text, from) => {
  let depth = 0;
  let pos = from;
  while (pos < text.length) {
    const code = text.charCodeAt(pos);
    if (code === QUOTE) {
      pos = skipString(text, pos);
      if (pos < 0 || depth === 0) return pos;
      continue;
    }
    if (code === OPEN_OBJECT || code === OPEN_LIST) depth++;
    else if (code === CLOSE_OBJECT || code === CLOSE_LIST) {
      if (depth === 0) return pos === from ? -1 : pos;
      depth--;
      if (depth === 0) return pos + 1;
    } else if (depth === 0 && (code === COMMA || isSpace(code))) return pos === from ? -1 : pos;
    pos++;
  }
  return depth === 0 && pos > from ? pos : -1;
};

const parsed = (text) => {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
};

// One packet: its envelope as JSON.parse reads it, `null` where a payload
// was, and the text of its payload under RAW_IN. undefined for a text this
// layer does not place.
const readPacket = (text) => {
  let pos = skipSpace(text, 0);
  if (text.charCodeAt(pos) !== OPEN_OBJECT) return undefined;
  pos = skipSpace(text, pos + 1);
  const cuts = {};
  let envelope = '';
  let from = 0;
  while (text.charCodeAt(pos) !== CLOSE_OBJECT) {
    if (text.charCodeAt(pos) !== QUOTE) return undefined;
    const end = skipString(text, pos);
    if (end < 0) return undefined;
    const key = text.slice(pos + 1, end - 1);
    if (key.includes('\\')) return undefined;
    pos = skipSpace(text, end);
    if (text.charCodeAt(pos) !== COLON) return undefined;
    const start = skipSpace(text, pos + 1);
    const stop = skipValue(text, start);
    if (stop < 0) return undefined;
    if (CUT.has(key)) {
      if (cuts[key] !== undefined) return undefined;
      cuts[key] = text.slice(start, stop);
      envelope += `${text.slice(from, start)}null`;
      from = stop;
    }
    pos = skipSpace(text, stop);
    if (text.charCodeAt(pos) === COMMA) pos = skipSpace(text, pos + 1);
    else if (text.charCodeAt(pos) !== CLOSE_OBJECT) return undefined;
  }
  if (skipSpace(text, pos + 1) !== text.length) return undefined;
  const packet = parsed(envelope + text.slice(from));
  if (packet === undefined) return undefined;
  const field = FIELD_OF[packet.type];
  // What this kind of packet does not carry its payload in is a field like
  // any other.
  for (const key in cuts) {
    if (key === field) continue;
    const value = parsed(cuts[key]);
    if (value === undefined) return undefined;
    packet[key] = value;
  }
  packet[RAW_IN] = field === undefined || cuts[field] === undefined ? null : cuts[field];
  return packet;
};

/**
 * The packet of a JSON message — or the array of them, for a batch — with
 * each payload left as text under RAW_IN; undefined where the message has
 * to be parsed whole.
 */
const readRaw = (text) => {
  let pos = skipSpace(text, 0);
  if (text.charCodeAt(pos) !== OPEN_LIST) return readPacket(text);
  const batch = [];
  pos = skipSpace(text, pos + 1);
  while (text.charCodeAt(pos) !== CLOSE_LIST) {
    const stop = skipValue(text, pos);
    if (stop < 0) return undefined;
    const item = readPacket(text.slice(pos, stop));
    if (item === undefined) return undefined;
    batch.push(item);
    pos = skipSpace(text, stop);
    if (text.charCodeAt(pos) === COMMA) {
      pos = skipSpace(text, pos + 1);
      // A comma promises another one.
      if (text.charCodeAt(pos) === CLOSE_LIST) return undefined;
    } else if (text.charCodeAt(pos) !== CLOSE_LIST) return undefined;
  }
  return skipSpace(text, pos + 1) === text.length ? batch : undefined;
};

/**
 * A JSON message as its packet or batch, null for one that is neither.
 * `raw`: the payloads are left as text (readRaw) — what a host with a
 * preParsing hook asks for. Without it the message is parsed whole, and read
 * raw only when that failed: a call whose args alone are broken is then
 * answered 400 under its id, not an error nobody can route.
 */
const readMessage = (text, raw = false) => {
  if (!raw) {
    const whole = parsed(text);
    if (whole !== undefined) return whole;
  }
  const packet = readRaw(text);
  if (packet !== undefined) return packet;
  return raw ? (parsed(text) ?? null) : null;
};

/**
 * The text a payload arrived in, beside the payload itself: a host that
 * parses its bodies (fastify) had it already, and its application may have
 * changed it since. The payload is what the call works with; the text is
 * for a preParsing hook, and counts only once such a hook answered another.
 */
class Beside {
  constructor(text) {
    this.text = text;
  }
}

/**
 * The payload of a packet that no preParsing hook is asked about, whichever
 * way its message was read. Throws where the text it was left as is no JSON.
 */
const payloadOf = (packet, field) => (typeof packet[RAW_IN] === 'string' ? JSON.parse(packet[RAW_IN]) : packet[field]);

module.exports = { FIELD_OF, skipSpace, skipValue, readRaw, readMessage, Beside, payloadOf };
