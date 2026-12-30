'use strict';

// How far the pages that read a stream of the server's let it be sent, for a
// worker's proxy: a stream reaches every page that holds it, the slowest
// reader is the one to wait for, and what goes upstream is the least of what
// they said. Over a small host of the proxy's — `send(packet)`, and `log`.
//
// Browser-budgeted.

const { shown } = require('../streams.js');

// How long the page whose limit holds a server stream back may say nothing
// before the pages beside it stop waiting for it (#least), and how often the
// worker looks (#watch). A reader that is taking chunks says its limit
// every ten seconds (PACE_REPEAT in streams.js): three of those missed is a
// page that is not there — and it is well inside the two sweeps a sender
// gives a receiver that went silent, which a minute was not.
const LIMIT_AGE = 30_000;
const LIMIT_TICK = 10_000;

class Limits {
  #host;
  // What each page that reads a stream said, and when: download id -> page
  // -> { limit, at }.
  #said = new Map();
  // Whose limit the least one is, by download id — the page the others wait
  // for — and the timer that asks how long it has said nothing (#watch).
  #holders = new Map();
  #ager = null;

  constructor(host) {
    this.#host = host;
  }

  // A page's word on a stream it reads. Answers what say() goes by, once the
  // connection is there to say it on.
  note(id, page, limit) {
    let said = this.#said.get(id);
    if (said === undefined) {
      said = new Map();
      this.#said.set(id, said);
    }
    said.set(page, { limit, at: Date.now() });
    if (said.size > 1) this.#watch();
    return said;
  }

  // Says upstream how far a stream may be sent: the least of what its readers
  // said (#least). Every word of a page goes up, a repeat too — it is what
  // tells the server that a reader is slow rather than gone. Nothing of a
  // record that was forgotten meanwhile: the stream ended, or its last reader
  // left.
  say(id, said = this.#said.get(id)) {
    if (said === undefined || this.#said.get(id) !== said) return;
    const least = this.#least(id, said);
    if (least !== Infinity) this.#host.send({ type: 'stream', id, status: 'limit', limit: least });
  }

  // Whether a page other than `page` is known to read the stream: it said a
  // limit.
  hasOther(id, page) {
    const said = this.#said.get(id);
    return said !== undefined && said.size - (said.has(page) ? 1 : 0) > 0;
  }

  // A page no longer reads one stream: what it said holds nobody back.
  part(id, page) {
    this.#said.get(id)?.delete(page);
    if (this.#holders.get(id) === page) this.#holders.delete(id);
  }

  // A page is gone: the readers that are left are the ones to wait for, and
  // on a connection that is there (`isLive`) the server hears of them.
  release(page, isLive) {
    for (const entry of this.#said) {
      if (!entry[1].delete(page)) continue;
      if (this.#holders.get(entry[0]) === page) this.#holders.delete(entry[0]);
      if (entry[1].size === 0) this.#said.delete(entry[0]);
      else if (isLive) this.say(entry[0], entry[1]);
    }
  }

  // A stream is over.
  forget(id) {
    this.#said.delete(id);
    this.#holders.delete(id);
  }

  // Every limit, with the connection they were said for.
  clear() {
    this.#said.clear();
    this.#holders.clear();
    if (this.#ager !== null) clearTimeout(this.#ager);
    this.#ager = null;
  }

  // The least of what the pages reading a stream said, or Infinity — and
  // whose it is: the page the others wait for (#holders). THAT page is let
  // go of once it has said nothing for LIMIT_AGE: a tab that froze, or died
  // without closing its port, would hold the stream of the page beside it
  // for good, and a reader that is alive says its limit every ten seconds.
  //
  // Only the page that holds the stream ages. The ones waiting behind it
  // say nothing either — a reader speaks as it reads, and there is nothing
  // for it to read — so a rule that dropped every quiet page dropped the
  // healthy one with the frozen one, and said nothing upstream at all. A
  // page that becomes the one to wait for starts its time then; and one let
  // go of by mistake comes back with its next word, as soon as bytes reach
  // it again.
  #least(id, said) {
    const now = Date.now();
    for (;;) {
      let least = Infinity;
      let holder = null;
      for (const entry of said) {
        if (entry[1].limit >= least) continue;
        least = entry[1].limit;
        holder = entry[0];
      }
      if (holder === null) {
        this.#holders.delete(id);
        return Infinity;
      }
      const word = said.get(holder);
      if (this.#holders.get(id) !== holder) {
        this.#holders.set(id, holder);
        word.at = now;
        return least;
      }
      if (now - word.at <= LIMIT_AGE) return least;
      said.delete(holder);
      this.#holders.delete(id);
      this.#host.log.debug({ event: 'proxy.limit.aged', id: shown(id), limit: least });
    }
  }

  // Armed while two pages or more read one server stream: each tick asks of
  // every such stream whether the page that holds it is still there
  // (#least), and says the next one's limit upstream when it was let go of —
  // nothing else: a word from here that changed nothing would be the worker
  // answering for pages that are gone. A page says its limit only as it
  // reads, so with the stream held nobody speaks, and nothing but a clock
  // finds the page that never will again: the stream stood until its
  // server stopped it for every page (408), the age of a limit never asked.
  #watch() {
    if (this.#ager !== null) return;
    this.#ager = setTimeout(() => {
      this.#ager = null;
      const isLive = this.#host.isLive();
      let again = false;
      for (const entry of this.#said) {
        const id = entry[0];
        const said = entry[1];
        if (said.size < 2) continue;
        const holder = this.#holders.get(id);
        const least = this.#least(id, said);
        const moved = least !== Infinity && this.#holders.get(id) !== holder;
        if (isLive && moved) this.#host.send({ type: 'stream', id, status: 'limit', limit: least });
        if (said.size > 1) again = true;
      }
      if (again) this.#watch();
    }, LIMIT_TICK);
    // Node: not a reason to keep a process alive. A worker's timer has none.
    this.#ager.unref?.();
  }
}

module.exports = { Limits };
