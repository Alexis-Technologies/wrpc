'use strict';

// The rooms a call joined for the identity it was admitted as
// (`Context#join`), kept for as long as that identity lasts on the
// connection. A room joined by `client.join` lives until it is left or the
// connection goes, whoever signs in or out; this is the membership that
// belongs to a user.
//
// One HOLD per identity and policy — the state the gate admitted the call
// as, and the effective policy of its procedure — with the rooms joined
// under it, and, where that policy asks a right, one per call: the right is
// to what the call named, and one hold for two organizations left both when
// one was lost, or neither. A call that joins many rooms holds one, asked
// about once; a room joined again is the last call's. A room is left once no
// hold keeps it.
//
// Browser-safe, like the client it serves: a PeerHost runs it.

const { WrpcError } = require('../errors.js');

// Past `maxSubscriptions` watches, or holds, on one connection: a forgotten
// `release()` shows as a refusal, not as memory.
const tooManyWatches = () => new WrpcError('Too many watches', { code: 429 });

// Past `maxHeldArgs`: what a right is asked again with is the args of its
// call, and how many of those there are, how large, is the peer's to choose.
const tooMuchHeld = () => new WrpcError('Too much held by watches and rooms', { code: 429 });

// About how many bytes a parsed payload takes, counted no further than past
// `limit`: a string by its characters, bytes by their length, and what holds
// them by a little for each. A payload a validator made cyclic ends at the
// limit too.
const NODE_WEIGHT = 16;
const weightOf = (payload, limit) => {
  let weight = 0;
  const pending = [payload];
  while (pending.length > 0 && weight <= limit) {
    const value = pending.pop();
    if (typeof value === 'string') weight += value.length;
    else if (typeof value === 'object' && value !== null) {
      weight += NODE_WEIGHT;
      if (ArrayBuffer.isView(value)) weight += value.byteLength;
      else {
        const keys = Object.keys(value);
        for (let i = 0; i < keys.length; i++) {
          weight += keys[i].length;
          pending.push(value[keys[i]]);
        }
      }
    }
  }
  return weight;
};

// Two entries of one identity under one policy. An identity that came to it
// since — a renewed credential moved it — is that one.
const sameAsker = (a, b) => a.state === b.state && a.policy === b.policy;
// The hold `watch` would join with; one that came to be the same is folded
// into the first.
const sameHold = (a, b) => sameAsker(a, b) && (a.context === b.context || a.policy?.asksRights !== true);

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
    // The holds of the same asker's other calls that have this room: the
    // word of this one stands for it from here on.
    const earlier = [];
    let freed = 0;
    // A copy: folding takes holds out of the set being walked.
    const holds = Array.from(this.#holds);
    for (let i = 0; i < holds.length; i++) {
      const other = holds[i];
      if (sameHold(other.watch.entry, watch.entry)) {
        if (hold === null) hold = other;
        else this.#fold(other, hold);
      } else if (sameAsker(other.watch.entry, watch.entry) && other.rooms.has(room)) {
        earlier.push(other);
        if (other.rooms.size === 1) freed++;
      }
    }
    if (hold !== null) watch.release();
    else hold = this.#hold(watch, freed);
    const isNew = !this.holds(room);
    const isWaiting = hold.rooms.has(room);
    hold.rooms.add(room);
    for (let i = 0; i < earlier.length; i++) this.#take(earlier[i], room);
    // An identity nobody had judged yet (a JWT whose first call was public):
    // the room is entered once a function vouched for it, never before —
    // however often it is joined meanwhile.
    const { judged } = hold.watch.entry;
    if (judged === null) return this.#enter(room);
    if (isWaiting) return false;
    judged.then((admitted) => {
      if (admitted && hold.rooms.has(room) && this.#holds.has(hold)) this.#enter(room);
    });
    return isNew;
  }

  /** `room` is not any hold's any more: left, or joined for good. */
  forget(room) {
    for (const hold of Array.from(this.#holds)) this.#take(hold, room);
  }

  // `room` out of one hold, which is over with its last one.
  #take(hold, room) {
    if (!hold.rooms.delete(room) || hold.rooms.size > 0) return;
    this.#holds.delete(hold);
    hold.watch.release();
  }

  // `freed`: the holds that are about to go for this one.
  #hold(watch, freed) {
    if (this.#holds.size - freed >= this.#max) {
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

module.exports = { tooManyWatches, tooMuchHeld, weightOf, Memberships };
