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

// Past `maxSubscriptions` watches, or holds, on one connection: a forgotten
// `release()` shows as a refusal, not as memory.
const tooManyWatches = () => new WrpcError('Too many watches', { code: 429 });

// The hold `watch` would join with: the same identity and policy. One that
// came to it since (a renewed credential moved it) is folded into the first.
const sameHold = (a, b) => a.state === b.state && a.policy === b.policy;

class Memberships {
  #holds = new Set();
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
    for (const hold of this.#holds) if (hold.rooms.has(room)) return true;
    return false;
  }

  /**
   * Joins `room` under `watch` — `{ signal, release, entry }` of the call's
   * identity, which this takes over: kept for a new hold, let go of for one
   * that the same identity already has. Answers whether the membership is
   * new — true for one that waits for its identity's first word.
   */
  join(watch, room) {
    if (watch.signal.aborted) return false;
    let hold = null;
    // A copy: folding takes holds out of the set being walked.
    const holds = Array.from(this.#holds);
    for (let i = 0; i < holds.length; i++) {
      const other = holds[i];
      if (!sameHold(other.watch.entry, watch.entry)) continue;
      if (hold === null) hold = other;
      else this.#fold(other, hold);
    }
    if (hold !== null) watch.release();
    else hold = this.#hold(watch);
    const kept = this.holds(room);
    hold.rooms.add(room);
    // An identity nobody had judged yet (a JWT whose first call was public):
    // the room is entered once a function vouched for it, never before.
    const { judged } = hold.watch.entry;
    if (judged === null || kept) return this.#enter(room);
    judged.then((admitted) => {
      if (admitted && this.holds(room)) this.#enter(room);
    });
    return true;
  }

  /** `room` is not any hold's any more: left, or joined for good. */
  forget(room) {
    for (const hold of Array.from(this.#holds)) {
      if (!hold.rooms.delete(room) || hold.rooms.size > 0) continue;
      this.#holds.delete(hold);
      hold.watch.release();
    }
  }

  #hold(watch) {
    if (this.#holds.size >= this.#max) {
      watch.release();
      throw tooManyWatches();
    }
    const hold = { watch, rooms: new Set() };
    this.#holds.add(hold);
    watch.signal.addEventListener('abort', () => this.#end(hold, watch.signal.reason), { once: true });
    return hold;
  }

  // Two holds of one identity, which a renewal made: one is enough.
  #fold(from, into) {
    for (const room of from.rooms) into.rooms.add(room);
    this.#holds.delete(from);
    from.watch.release();
  }

  // The identity is over: out of every room no other hold keeps, and the
  // peer is told — unless the connection itself went (a ClosedError), when
  // nobody is left to tell and the registry let go of it already.
  #end(hold, reason) {
    this.#holds.delete(hold);
    const left = [];
    for (const room of hold.rooms) {
      if (!this.holds(room) && this.#exit(room)) left.push(room);
    }
    if (left.length > 0 && typeof reason?.code === 'number') this.#say(left, reason);
  }
}

module.exports = { tooManyWatches, Memberships };
