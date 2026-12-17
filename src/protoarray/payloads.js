'use strict';

// Typed payloads (protocol.md#typed-payloads): a payload written by the
// schema of the procedure, event or answer it belongs to, where both ends
// hold that schema — a positional array in the text form, its binary wire
// in the binary one — instead of its JSON.
//
// A payload is named by a KEY, its part and its target: `a:<unit/method>`
// the args of a call or a subscribe, `r:<unit/method>` a call's result,
// `d:<unit/method>` a feed's values, `o:<unit/event>` an event a client
// sends, `e:<unit/event>` one a server sends, `q:<unit/event>` the answer
// to an ask. A client offers the keys it holds a schema of, with the
// schema's id (`pt` on a ping); the server answers with the ones it holds
// the same schema of and types (`pt` on the pong). A packet with a typed
// payload says so by its tag, so no message waits on the agreement: an end
// reads every key it offered or accepted, and writes the ones agreed.

// What a payload's schema is compiled to: protoarray's Schema, or a schema
// of a standalone module (`wrpc types --protoarray`, protoarray toSource),
// held to the same shape.
const isCompiled = (value) =>
  value !== null &&
  typeof value === 'object' &&
  typeof value.id === 'string' &&
  typeof value.encode === 'function' &&
  typeof value.decode === 'function';

// A schema whose binary wire writes its long strings as UTF-8 (protoarray
// 3.1's `strings: 'utf8'`), which every reader since protoarray 2.1 reads —
// or, built by a protoarray without the option, as UTF-16: the same values
// in more bytes. Neither the id nor the text wire depends on it.
const UTF8 = Object.freeze({ strings: 'utf8' });
const utf8Schema = (protoarray, source) => {
  try {
    return protoarray.Schema.from(source, UTF8);
  } catch (error) {
    if (error?.code !== 'ALX_ERR_INVALID_OPTIONS') throw error;
    return protoarray.Schema.from(source);
  }
};

/**
 * The payload table of one connection, in its form. `offer(key, compiled)`
 * makes a key readable, `agree(key)` writable (an offered key only).
 */
const createTable = (form) => {
  const readable = new Map();
  const writable = new Map();
  return {
    form,
    offer(key, compiled) {
      readable.set(key, compiled);
    },
    agree(key) {
      const compiled = readable.get(key);
      if (compiled !== undefined) writable.set(key, compiled);
    },
    /** How many keys this connection writes typed. */
    get size() {
      return writable.size;
    },
    /** Whether this connection writes `key` typed. */
    has(key) {
      return writable.has(key);
    },
    /** The payload in the wire of its key's schema, in this form — or null where the key is not agreed. */
    write(key, value) {
      const compiled = writable.get(key);
      if (compiled === undefined) return null;
      return form === 'text' ? compiled.encode(value) : compiled.toBinary(value);
    },
    /** The value of a typed payload; throws for a key this end never offered or accepted. */
    read(key, raw) {
      const compiled = readable.get(key);
      if (compiled === undefined) throw new TypeError(`protoarray: a typed payload of ${key}, which was never agreed`);
      return form === 'text' ? compiled.decode(raw) : compiled.fromBinary(raw);
    },
  };
};

module.exports = { isCompiled, utf8Schema, createTable };
