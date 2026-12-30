'use strict';

// Typed payloads, the client's half (protocol.md#typed-payloads): the
// schemas this client holds by payload key — its codec's contract, and
// what introspection's snapshots compiled to — offered to the server on a
// ping (`pt`: `[key, schema id]`), which its pong answers with the ones it
// types. Every key offered is readable from then on; one is written typed
// once the pong took it.
//
// The codec brings it (`clientPayloads` in ./index.js), so a client without
// one carries none of it. The client owns the connection and the packets,
// and hands this a small `host`: `table()` the current connection's payload
// table or null, `offers()` whether this connection may agree on any (a
// persistent one, never behind a worker proxy, which forwards the server's
// packets to its pages as they are), `send(packet)` and `debug(entry)`.
//
// A key is `<part>:<target>` and is built only where it is used: a call on
// a connection that types nothing reads its table's size, and writes no
// string.

const { TYPED_IN, TYPED_OUT } = require('../wire.js');
const { WrpcError } = require('../errors.js');

class ClientPayloads {
  #host;
  #compile;
  #schemas = new Map();
  // The offers whose pong has not come yet, in the order their pings left.
  #offers = [];
  /** Whether this connection was offered any: the server may answer typed from then on. */
  isOffered = false;

  /**
   * `compile(source)` is the codec's, `contract` the schemas its option of
   * that name holds, compiled, by payload key.
   */
  constructor(host, compile, contract) {
    this.#host = host;
    this.#compile = compile;
    for (const entry of contract) {
      if (entry[1] !== null) this.#schemas.set(entry[0], entry[1]);
    }
  }

  /** The schema this client holds of `part` of `target`, or undefined. */
  schemaOf(part, target) {
    if (this.#schemas.size === 0) return undefined;
    return this.#schemas.get(`${part}:${target}`);
  }

  /**
   * The schemas of a unit's typed payloads, from the snapshots its
   * introspection carried (`introspection: { snapshots: true }`), compiled
   * by the codec's injected protoarray — and offered, on a live connection.
   */
  learnUnit(unit, instance, active) {
    const learnt = [];
    const learn = (key, snapshot) => {
      if (snapshot === undefined || this.#schemas.has(key)) return;
      const compiled = this.#compile(snapshot);
      if (compiled === null) return;
      this.#schemas.set(key, compiled);
      learnt.push(key);
    };
    for (const name of Object.keys(instance)) {
      const info = instance[name];
      if (typeof info !== 'object' || info === null) continue;
      if (name === 'on' || name === 'emits') {
        for (const event of Object.keys(info)) {
          const snapshots = info[event]?.snapshots;
          if (typeof snapshots !== 'object' || snapshots === null) continue;
          if (name === 'on') learn(`o:${unit}/${event}`, snapshots.args);
          else {
            learn(`e:${unit}/${event}`, snapshots.data);
            learn(`q:${unit}/${event}`, snapshots.returns);
          }
        }
        continue;
      }
      const { snapshots } = info;
      if (typeof snapshots !== 'object' || snapshots === null) continue;
      learn(`a:${unit}/${name}`, snapshots.args);
      learn(`r:${unit}/${name}`, snapshots.result);
      learn(`d:${unit}/${name}`, snapshots.data);
    }
    if (learnt.length > 0 && active) this.offer(learnt);
  }

  /** A new connection agreed on nothing yet: everything held is offered. */
  opened() {
    this.#offers = [];
    this.isOffered = false;
    this.offer(null);
  }

  /**
   * Offers `keys` — the ones a load just learned, or null for all — on a
   * connection that agreed on a negotiated codec.
   */
  offer(keys) {
    const table = this.#host.table();
    // A request/response carrier has no connection to agree on: every
    // request meets a server that knows nothing of the last one's.
    if (table === null || this.#schemas.size === 0 || !this.#host.offers()) return;
    const offer = [];
    const entries = [];
    for (const key of keys ?? this.#schemas.keys()) {
      const compiled = this.#schemas.get(key);
      if (compiled === undefined || (table.form === 'binary' && compiled.toBinary === null)) continue;
      table.offer(key, compiled);
      offer.push([key, compiled.id]);
      entries.push(key);
    }
    if (offer.length === 0) return;
    this.#offers.push({ table, keys: entries });
    this.isOffered = true;
    try {
      this.#host.send({ type: 'ping', pt: offer });
    } catch {
      // Not connected: the next open offers everything again.
      this.#offers.pop();
    }
  }

  /** The pong of an offer: the indices it took, typed from here on. */
  agreed(taken) {
    const offer = this.#offers.shift();
    if (offer === undefined || offer.table !== this.#host.table() || !Array.isArray(taken)) return;
    for (const index of taken) {
      if (Number.isInteger(index) && offer.keys[index] !== undefined) offer.table.agree(offer.keys[index]);
    }
  }

  /**
   * An outbound packet with its payload written by its schema, where the
   * connection agreed on `part` of `target`: the codec writes it under the
   * payload's typed tag.
   */
  typed(packet, part, target, value) {
    const table = this.#host.table();
    if (table === null || table.size === 0 || value === undefined) return packet;
    const key = `${part}:${target}`;
    try {
      const typed = table.write(key, value);
      if (typed !== null) packet[TYPED_OUT] = typed;
    } catch (error) {
      // What its schema does not describe leaves as JSON, for the far end
      // to answer as it answers a JSON client — a 400 from its own check —
      // where the throw came out of the call before it left.
      this.#host.debug({ event: 'payload.untyped', key, err: error });
    }
    return packet;
  }

  /**
   * A typed packet's payload as the far end will read it, the schema's
   * projection — or `value`, the packet typed no more: untyped to begin
   * with, or given a shape by a hook that its schema writes and cannot read.
   */
  projected(packet, part, target, value) {
    if (packet[TYPED_OUT] === undefined) return value;
    const key = `${part}:${target}`;
    try {
      return this.#host.table().read(key, packet[TYPED_OUT]);
    } catch (error) {
      this.#host.debug({ event: 'payload.untyped', key, err: error });
      packet[TYPED_OUT] = undefined;
      return value;
    }
  }

  /**
   * A REST result written by `compiled`: the body names the schema's id
   * (`; schema=<id>`), held to the one this client read it with.
   */
  rest(compiled, res) {
    if (!res.type.includes(`schema=${compiled.id}`)) {
      throw new WrpcError('A typed REST result of another schema', { code: 500, expose: true });
    }
    try {
      return compiled.decode(JSON.parse(res.text));
    } catch (cause) {
      throw new WrpcError('Invalid typed result', { code: 500, cause });
    }
  }

  /** The connection's table of typed payloads, or null. */
  get table() {
    return this.#host.table();
  }

  /** An inbound payload, read by its schema where it arrived typed. */
  untyped(packet, part, target, value) {
    if (packet[TYPED_IN] !== true) return value;
    return this.#host.table().read(`${part}:${target}`, value);
  }
}

module.exports = { ClientPayloads };
