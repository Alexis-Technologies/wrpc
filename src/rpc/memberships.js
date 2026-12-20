'use strict';

// The rooms a call joined for the identity it was admitted as
// (`Context#join`), kept for as long as that identity lasts on the
// connection. A room joined by `client.join` lives until it is left or the
// connection goes, whoever signs in or out; this is the membership that
// belongs to a user.
//
// One HOLD per identity and policy — the state the gate admitted the call
// as, and the effective policy of its procedure — with the rooms joined
// under it: a peer that calls `join` a thousand times holds one, which the
// gate looks at once per interval, where one per call asked `authorize` the
// same question a thousand times. A room is left once no hold keeps it.
//
// Browser-safe, like the client it serves: a PeerHost runs it.

const { WrpcError } = require('../errors.js');

// The hold `watch` would join with: the same identity and policy. One that
// came to it since (a renewed credential moved it) is folded into the first.
const sameHold = (a, b) => a.state === b.state && a.policy === b.policy;

class Memberships {
  #holds = [];
  #enter;
  #exit;
  #say;
  #max;

  // `enter(room)` / `exit(room)` touch the registry alone; `say(rooms,
  // refused)` tells the peer what it was taken out of.
  constructor({ enter, exit, say, max }) {
    this.#enter = enter;
    this.#exit = exit;
    this.#say = say;
    this.#max = max;
  }

  /** Whether some hold keeps `room`. */
  holds(room) {
    const holds = this.#holds;
    for (let i = 0; i < holds.length; i++) if (holds[i].rooms.has(room)) return true;
    return false;
  }

  /**
   * Joins `room` under `watch` — `{ signal, release, entry }` of the call's
   * identity, which this takes over: kept for a new hold, let go of for one
   * that the same identity already has. Answers whether the membership is
   * new.
   */
  join(watch, room) {
    if (watch.signal.aborted) return false;
    let hold = null;
    const holds = this.#holds;
    for (let i = 0; i < holds.length; i++) {
      const other = holds[i];
      if (!sameHold(other.watch.entry, watch.entry)) continue;
      if (hold === null) hold = other;
      else this.#fold(other, hold);
    }
    if (hold !== null) watch.release();
    else hold = this.#hold(watch);
    hold.rooms.add(room);
    return this.#enter(room);
  }

  /** `room` is not any hold's any more: left, or joined for good. */
  forget(room) {
    const holds = this.#holds.slice();
    for (let i = 0; i < holds.length; i++) {
      const hold = holds[i];
      if (!hold.rooms.delete(room) || hold.rooms.size > 0) continue;
      this.#drop(hold);
      hold.watch.release();
    }
  }

  #hold(watch) {
    if (this.#holds.length >= this.#max) {
      watch.release();
      throw new WrpcError('Too many watches', { code: 429 });
    }
    const hold = { watch, rooms: new Set() };
    this.#holds.push(hold);
    watch.signal.addEventListener('abort', () => this.#end(hold, watch.signal.reason), { once: true });
    return hold;
  }

  // Two holds of one identity, which a renewal made: one is enough.
  #fold(from, into) {
    for (const room of from.rooms) into.rooms.add(room);
    this.#drop(from);
    from.watch.release();
  }

  #drop(hold) {
    const index = this.#holds.indexOf(hold);
    if (index >= 0) this.#holds.splice(index, 1);
  }

  // The identity is over: out of every room no other hold keeps, and the
  // peer is told — unless the connection itself went (a ClosedError), when
  // nobody is left to tell and the registry let go of it already.
  #end(hold, reason) {
    this.#drop(hold);
    const left = [];
    for (const room of hold.rooms) {
      if (!this.holds(room) && this.#exit(room)) left.push(room);
    }
    if (left.length > 0 && typeof reason?.code === 'number') this.#say(left, reason);
  }
}

module.exports = { Memberships };
