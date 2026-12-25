'use strict';

// What outlives an admission under the per-call gate — a feed, a call's
// `Context#watch` — kept for as long as the identity it was admitted as
// lasts on its connection: looked at again once per `revalidate` with the
// admission a call takes (the gate's, through its host) and the rights it had
// passed, asked with the args it had passed them with; moved to a renewed
// credential of the same caller, ended with the refusal that ends it. One
// timer per connection. The gate owns the admission and hands this a small
// host, as the client hands `Renewal` one. Browser-safe, like the gate.

const {
  RETRY_BASE,
  MAX_TIMER,
  LOUD_INTERVAL,
  refusal,
  followGrant,
  STORE_DOWN,
  isThenable,
  isExpired,
  overOf,
  intervalOf,
  isFinal,
  LATE,
  within,
} = require('./states.js');
const { WrpcError } = require('../errors.js');

// How long one look may take before the sweep goes on without it — and a
// recheck answers: a function that hangs must not keep the feeds behind it
// unchecked, nor the caller of `recheck` waiting.
const RECHECK_DEADLINE = 5_000;
// The looks a recheck asks for that may say nothing — a function that threw
// or hung, a 408, a 429, a 5xx — before what they ask about ends 403: the
// owner's word, a right nobody could confirm after a recheck is not kept.
const RECHECK_ATTEMPTS = 3;
// How many looks of one connection are taken at once: each is a read of the
// application's database, most likely, and one that hangs holds up its own
// RECHECK_DEADLINE and nobody else's.
const LOOKS_AT_ONCE = 8;

// An interval a little short of its length: the feeds of a thousand
// connections that came back together do not ask the store together.
const spread = (interval) => interval * (0.8 + Math.random() * 0.2);

class Watches {
  #host;
  // When the last loud line of a recheck's undecided look was said.
  #said = 0;

  // `host.admit(client, context, policy, state, grant)` is the admission a
  // call takes, with the `authorize` it had passed behind it;
  // `host.connectionState(client)` the connection's own state now.
  constructor(host) {
    this.#host = host;
  }

  /**
   * Keeps an entry under watch: `policy` is what it is looked at under,
   * `state` the identity it runs on, `grant` what its rights are asked with,
   * `verdict` the first word on a token nobody had judged (a promise; null
   * where an admission came first), and `fresh` says that admission ran its
   * functions just now. Answers it.
   */
  keep(client, { controller, policy, state, context, grant, onAdmitted, verdict, fresh }) {
    const memory = client.authState;
    const principal = context.principal ?? state.admitted ?? state.principal;
    const entry = {
      controller,
      policy,
      context,
      grant,
      principal,
      state,
      dueAt: Infinity,
      subject: undefined,
      onAdmitted,
      // The first word on a token nobody had judged, while it is on its way:
      // what `Memberships` enters a room on.
      judged: null,
      // The looks a recheck asked for that may still say nothing (`#owe`),
      // 0 when none is owed; and whether a look is being taken now — two
      // sweeps (the timer's and a recheck's) used to look at it twice.
      owed: 0,
      looking: false,
    };
    state.feeds++;
    memory.feeds ??= new Map();
    memory.feeds.set(controller, entry);
    if (verdict !== null) {
      entry.judged = this.#judge(client, memory, entry, verdict);
      return entry;
    }
    const interval = intervalOf(policy);
    // A row is as fresh as its read. A state without one (a JWT, a packet
    // credential a function judged) was judged by its functions in the very
    // admission that gave this invocation, and is not asked again at once.
    const from = fresh ? Date.now() : state.checkedAt;
    entry.dueAt = interval > 0 ? from + spread(interval) : Infinity;
    // A recheck came since the rights were asked about, and heard nothing of
    // what was not here yet: they are asked again, at once.
    if (grant !== null && grant.rechecks !== memory.rechecks) {
      entry.dueAt = 0;
      entry.owed = RECHECK_ATTEMPTS;
    }
    // The connection signed somebody in while the invocation was awaiting:
    // whose that session is, is asked now.
    const current = state.own ? this.#host.connectionState(client) : state;
    if (current !== state) {
      this.#move(entry, current);
      void this.#sweep(client, memory);
      return entry;
    }
    // Over already: whatever ended it came between the verdict and here.
    const over = overOf(state, Date.now());
    if (over === null) this.#arm(client, memory);
    else if (this.#finish(memory, entry, refusal(401, over))) void this.#sweep(client, memory);
    return entry;
  }

  unwatch(client, controller) {
    const entry = client.authState?.feeds?.get(controller);
    if (entry !== undefined) this.#drop(client.authState, entry);
  }

  /** Ends what an invocation left behind without the right it was to be given (`grant`: the invocation's). */
  withdraw(client, grant, refused) {
    const memory = client.authState;
    if (memory === null || memory.feeds === null) return;
    for (const entry of Array.from(memory.feeds.values())) {
      if (entry.grant !== null && entry.grant.of === grant) this.#end(memory, entry, refused);
    }
  }

  /** Ends what one state admitted; what the connection's session did with `state` null. */
  end(client, state, reason) {
    const memory = client.authState;
    if (memory === null || memory.feeds === null) return;
    const entries = Array.from(memory.feeds.values());
    let moved = false;
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      if (state === null ? entry.state.credential === null : entry.state === state) {
        if (this.#finish(memory, entry, refusal(401, reason))) moved = true;
      }
    }
    if (moved) void this.#sweep(client, memory);
  }

  /** The connection has another state of its own: what the one before admitted moves to it, to be asked about. */
  replaced(client) {
    const memory = client.authState;
    if (memory === null || memory.feeds === null || memory.feeds.size === 0) return;
    const next = this.#host.connectionState(client);
    for (const entry of memory.feeds.values()) {
      if (entry.state.own && entry.state !== next) this.#move(entry, next);
    }
    void this.#sweep(client, memory);
  }

  /**
   * Makes what `states` admitted, or what runs as `subject` under a policy of
   * its own, due at once — owing an answer (`#owe`) — and looks at it.
   */
  async recheck(client, memory, subject, states) {
    if (memory.feeds === null) return;
    let due = false;
    for (const entry of memory.feeds.values()) {
      if (!states.has(entry.state) && entry.principal?.id !== subject) continue;
      entry.dueAt = 0;
      if (entry.owed === 0) entry.owed = RECHECK_ATTEMPTS;
      due = true;
    }
    if (due) await this.#sweep(client, memory);
  }

  /** Ends what `names(holder, token, id)` names by its own principal: a policy of its own may run as somebody its state does not name. */
  revoke(client, names, reason) {
    const memory = client.authState;
    if (memory === null || memory.feeds === null || memory.feeds.size === 0) return;
    for (const entry of Array.from(memory.feeds.values())) {
      const holder = entry.state.session ?? entry.state;
      const token = entry.state.credential ?? entry.state.session?.token;
      if (!names(holder, token, entry.principal?.id)) continue;
      if (this.#finish(memory, entry, refusal(401, reason))) void this.#sweep(client, memory);
    }
  }

  // The first word on a token nobody had judged: it starts the watch's
  // looks, or ends it — on any refusal, as a call would be refused, and on a
  // function that threw. Answers whether it was admitted.
  async #judge(client, memory, entry, pending) {
    let refused = null;
    try {
      refused = await pending;
    } catch (error) {
      client.log.error({ event: 'auth.watch', err: error, method: entry.context.method });
      refused = new WrpcError('Authentication failed', { code: 500, cause: error });
    }
    entry.judged = null;
    // Gone meanwhile, or on its way to a session somebody started: that one
    // is asked about by the sweep.
    if (!memory.feeds.has(entry.controller) || entry.subject !== undefined) return false;
    if (refused !== null) {
      this.#end(memory, entry, refused);
      return false;
    }
    entry.principal = entry.state.admitted;
    const interval = intervalOf(entry.policy);
    entry.dueAt = interval > 0 ? Date.now() + spread(interval) : Infinity;
    this.#arm(client, memory);
    // The code that took the watch had no principal to read: this is the first.
    if (entry.onAdmitted !== null) this.#tell(client, entry);
    return true;
  }

  // Onto another state of the connection, to be looked at at once: the
  // caller it was admitted for is asked to be the same (`subject`).
  #move(entry, next) {
    entry.state.feeds--;
    next.feeds++;
    entry.state = next;
    entry.subject = entry.principal?.id ?? null;
    entry.dueAt = 0;
  }

  // The end of what a state admitted, unless its credential ran out and
  // another of this connection is the same caller's — a packet credential
  // renewed before the one it replaces expired: then the feed goes on under
  // that one, which its next look checks (`subject`). A revocation and a
  // right taken away are ends whatever else the connection holds. Answers
  // whether it moved.
  #finish(memory, entry, refused) {
    const heir = refused.details?.reason === 'expired' ? this.#heirOf(memory, entry) : null;
    if (heir === null) {
      this.#end(memory, entry, refused);
      return false;
    }
    this.#move(entry, heir);
    return true;
  }

  // The freshest state of this connection that a function or the store last
  // said is the caller `entry` was admitted for, and that still holds.
  #heirOf(memory, entry) {
    const id = entry.subject ?? entry.principal?.id;
    if (typeof id !== 'string') return null;
    const now = Date.now();
    const fits = (state) =>
      state !== entry.state &&
      state.admitted?.id === id &&
      overOf(state, now) === null &&
      !isExpired(state.admitted, now);
    let heir = memory.own !== null && fits(memory.own) ? memory.own : null;
    if (memory.states === null) return heir;
    for (const state of memory.states.values()) if (fits(state)) heir = state;
    return heir;
  }

  // Dropped before it is told: a hook of the feed's that never settles must
  // not keep an ended feed, and its connection, under watch.
  #end(memory, entry, refused) {
    this.#drop(memory, entry);
    entry.controller.abort(refused);
  }

  #drop(memory, entry) {
    if (!memory.feeds.delete(entry.controller)) return;
    entry.state.feeds--;
    if (memory.feeds.size > 0) return;
    clearTimeout(memory.timer);
    memory.timer = null;
  }

  // One timer per connection, at the soonest moment one of its feeds must
  // be looked at again.
  #arm(client, memory) {
    clearTimeout(memory.timer);
    memory.timer = null;
    let at = Infinity;
    for (const { principal, state, dueAt, subject, looking } of memory.feeds.values()) {
      // One on its way to another session has outlived the principal it had.
      const own = subject === undefined ? principal?.expiresAt : undefined;
      const held = state.principal?.expiresAt;
      // One whose look is being taken is armed for once that look is over.
      const next = looking ? at : dueAt;
      at = Math.min(at, next, typeof own === 'number' ? own : at, typeof held === 'number' ? held : at);
    }
    if (at === Infinity) return;
    const delay = Math.min(MAX_TIMER, Math.max(0, at - Date.now()));
    memory.timer = setTimeout(() => void this.#sweep(client, memory), delay);
    if (typeof memory.timer.unref === 'function') memory.timer.unref();
  }

  // What passed ends first, and the next timer is armed, before anything is
  // asked: a store or a function that hangs holds up the second looks, never
  // an `expiresAt`.
  async #sweep(client, memory) {
    const now = Date.now();
    const due = [];
    for (const entry of Array.from(memory.feeds.values())) {
      // A feed on its way to another session is asked about below.
      const moving = entry.subject !== undefined;
      const over = overOf(entry.state, now) ?? (!moving && isExpired(entry.principal, now) ? 'expired' : null);
      // One that moved to a renewed credential is due at once.
      if (over !== null && !this.#finish(memory, entry, refusal(401, over))) continue;
      if (entry.dueAt <= now && !entry.looking) {
        const interval = intervalOf(entry.policy);
        entry.dueAt = interval > 0 ? now + spread(interval) : Infinity;
        due.push(entry);
      }
    }
    this.#arm(client, memory);
    // A few at a time; a connection's feeds share its store read all the same.
    let next = 0;
    const looks = async () => {
      while (next < due.length) {
        const entry = due[next++];
        if (!memory.feeds.has(entry.controller) || entry.looking) continue;
        entry.looking = true;
        try {
          await this.#look(client, memory, entry);
        } finally {
          entry.looking = false;
        }
      }
    };
    const running = [];
    for (let i = 0; i < due.length && i < LOOKS_AT_ONCE; i++) running.push(looks());
    await Promise.all(running);
    // What a look set while it was being taken — a retry, a recheck that came
    // meanwhile — is armed once the looks are over.
    if (due.length > 0) this.#arm(client, memory);
  }

  // The admission a call takes, for a feed that runs; a row read for this
  // connection within half the interval needs no second read.
  async #look(client, memory, entry) {
    const { context, policy, state, grant, subject } = entry;
    const before = context.principal;
    const look = { ...policy, revalidate: intervalOf(policy) / 2 };
    followGrant(grant);
    // An invocation still on its way has not been asked for its last right
    // yet: this look will not ask it, and settles nothing of it.
    const isWhole = policy.authorize.length === 0 || grant.isAuthorized;
    let refused = LATE;
    try {
      const verdict = Promise.resolve(this.#host.admit(client, context, look, state, grant));
      refused = await within(verdict, RECHECK_DEADLINE);
    } catch (error) {
      // An `authenticate` that threw: who the caller is could not be asked,
      // and the feed goes on until it can.
      client.log.error({ event: 'auth.watch', err: error, method: context.method });
    }
    if (!memory.feeds.has(entry.controller)) return;
    // Moved meanwhile — a token renewed while the row of the one before was
    // read again: what was said is of that one, whose end is its renewal,
    // and the feed's next look is the new session's.
    if (entry.state !== state) return;
    if (refused !== null) {
      context.principal = before;
      if (refused !== LATE && isFinal(refused)) {
        if (this.#finish(memory, entry, refused)) void this.#sweep(client, memory);
        return;
      }
      // A look a recheck asked for said nothing: asked again, and not for
      // ever (`#owe`). Under `revalidate: 0` there used to be no next look.
      if (entry.owed > 0) return void this.#owe(client, memory, entry, refused);
      // Whose session this is now is still to be told: soon, not at the next
      // interval — there may be none.
      if (subject === undefined) return;
      entry.dueAt = Date.now() + RETRY_BASE;
      return void this.#arm(client, memory);
    }
    entry.principal = context.principal;
    entry.subject = undefined;
    // Another caller's session, or one that cannot say whose it is.
    const moved = subject !== undefined && (subject === null || entry.principal?.id !== subject);
    if (moved) return void this.#end(memory, entry, refusal(401, 'expired'));
    // Passed on the row a recheck asked for: what it owed is said. Passed on
    // the row in hand, the store having been resting: asked once more.
    // So is one that could not ask every right.
    if (entry.owed > 0) {
      if (state.known === state.wanted && isWhole) entry.owed = 0;
      else entry.dueAt = Date.now() + RETRY_BASE;
    }
    this.#arm(client, memory);
    if (entry.onAdmitted !== null) this.#tell(client, entry);
  }

  // A look a recheck asked for that said nothing — a function threw or hung,
  // a 408, a 429, a 5xx: asked again a growing wait apart, and refused 403
  // after the last of RECHECK_ATTEMPTS. A store that could not be asked
  // counts none: a store that fails ends nothing.
  #owe(client, memory, entry, refused) {
    const now = Date.now();
    if (refused !== LATE && STORE_DOWN.has(refused)) {
      entry.dueAt = now + RETRY_BASE;
      return void this.#arm(client, memory);
    }
    entry.owed--;
    const left = entry.owed;
    // Late, or a function that threw (said as `auth.watch`): nothing to name.
    const cause = refused === LATE ? undefined : refused;
    const level = now - this.#said < LOUD_INTERVAL ? 'debug' : 'warn';
    if (level === 'warn') this.#said = now;
    client.log[level]({ event: 'auth.recheck.undecided', method: entry.context.method, code: cause?.code, left });
    if (left === 0) return void this.#end(memory, entry, refusal(403, 'forbidden', cause));
    entry.dueAt = now + RETRY_BASE * 2 ** (RECHECK_ATTEMPTS - left - 1);
    this.#arm(client, memory);
  }

  // What a watch is told of a look that passed: the principal, its roles as
  // they are now. A listener that throws is said and ends nothing.
  #tell(client, entry) {
    const said = (error) => client.log.error({ event: 'auth.watch', err: error, method: entry.context.method });
    try {
      const answer = entry.onAdmitted(entry.principal);
      if (isThenable(answer)) answer.then(null, said);
    } catch (error) {
      said(error);
    }
  }
}

module.exports = { RECHECK_DEADLINE, Watches };
