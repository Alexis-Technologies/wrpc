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
 * The payload table of a connection, in its form: what it reads typed
 * (`offer(key, compiled)`) and what it writes typed (`agree(key)`, an
 * offered key only).
 *
 * A table is one connection's until it is SEALED: a host seals the table
 * of an agreement and hands it to every connection that makes the same
 * offer (`agreePayloads` in src/rpc/payloads.js) — an application's clients
 * offer the same few hundred keys, and a table for each of them was the
 * same two maps again, 58 KiB a connection for 800 keys. A sealed table
 * takes no key; a connection that offers more afterwards takes a `fork`.
 * The maps are made with the first key: a connection that agrees on
 * nothing holds none.
 */
class PayloadTable {
  #readable = null;
  #writable = null;
  #sealed = false;

  // `stateless`: the table of a request/response carrier, which has no
  // connection to agree on anything — it takes no key, and never will.
  constructor(form, stateless = false) {
    this.form = form;
    this.stateless = stateless;
    this.#sealed = stateless;
  }

  /** Whether this table is shared, and takes no further key. */
  get sealed() {
    return this.#sealed;
  }

  /** How many keys this connection writes typed. */
  get size() {
    return this.#writable === null ? 0 : this.#writable.size;
  }

  offer(key, compiled) {
    if (this.#sealed) return;
    this.#readable ??= new Map();
    this.#readable.set(key, compiled);
  }

  agree(key) {
    if (this.#sealed || this.#readable === null) return;
    const compiled = this.#readable.get(key);
    if (compiled === undefined) return;
    this.#writable ??= new Map();
    this.#writable.set(key, compiled);
  }

  /** Whether this connection writes `key` typed. */
  has(key) {
    return this.#writable !== null && this.#writable.has(key);
  }

  /** The payload in the wire of its key's schema, in this form — or null where the key is not agreed. */
  write(key, value) {
    const compiled = this.#writable === null ? undefined : this.#writable.get(key);
    if (compiled === undefined) return null;
    return this.form === 'text' ? compiled.encode(value) : compiled.toBinary(value);
  }

  /** The value of a typed payload; throws for a key this end never offered or accepted. */
  read(key, raw) {
    const compiled = this.#readable === null ? undefined : this.#readable.get(key);
    if (compiled === undefined) throw new TypeError(`protoarray: a typed payload of ${key}, which was never agreed`);
    return this.form === 'text' ? compiled.decode(raw) : compiled.fromBinary(raw);
  }

  /** This table, shared from here on: it takes no further key. */
  seal() {
    this.#sealed = true;
    return this;
  }

  /** A table of its own with the same keys, for a connection that offers more. */
  fork() {
    const copy = new PayloadTable(this.form);
    if (this.#readable !== null) copy.#readable = new Map(this.#readable);
    if (this.#writable !== null) copy.#writable = new Map(this.#writable);
    return copy;
  }
}

const createTable = (form) => new PayloadTable(form);

// The table of every request of a request/response carrier, by form.
const STATELESS = Object.freeze({
  __proto__: null,
  text: Object.freeze(new PayloadTable('text', true)),
  binary: Object.freeze(new PayloadTable('binary', true)),
});

module.exports = { isCompiled, utf8Schema, createTable, STATELESS };
