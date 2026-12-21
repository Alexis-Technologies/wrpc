'use strict';

// The per-call gate: what a host runs on every call, subscribe and inbound
// event of a procedure whose effective auth policy is enabled — identity
// (401, with a reason) and then rights (403). A host builds one when any
// level of the policy was set; without one, the dispatcher keeps the 3.1
// check (`hasSession`, 403 / 503) byte for byte.
//
// One admission for everything that asks: a call, a feed at its start and
// again while it runs, a cluster ask on behalf of a caller. What differs is
// whose identity is asked about — the STATE: the connection's session, the
// connection's token a store does not know, a packet's own credential.
//
// Browser-safe and require-light: a WebRTC PeerHost may be handed one.

const { DEFAULT_REVALIDATE, isJsonValue, normalizeAuth, resolveAuth } = require('./policy.js');
const { ConfigError, WrpcError } = require('../errors.js');

const DEFAULT_MAX_CREDENTIAL = 8192;
// The packet credentials one connection's gate remembers at once: a page
// presents one, a worker proxy one per page behind it. Past it, the oldest
// that no feed runs on is looked up again when it comes back.
const MAX_CREDENTIALS = 16;
// The credentials one connection may present that turn out to be nobody's,
// in a window, and how many of them are asked about at once: each is a read
// of the store, or a signature to verify, that anyone could drive.
const MAX_REFUSED = 32;
const REFUSED_WINDOW = 10_000;
const MAX_LOOKUPS = 32;
// A credential the store did not know is asked about again after this long:
// the row of a sign-in made a moment ago may have been on its way.
const MISS_AGE = 1_000;
// A store that failed is asked again after a growing wait, not on the next
// call: a store that is down is not hammered by every connection at once.
const RETRY_BASE = 1_000;
const RETRY_MAX = 30_000;
// How long one feed's second look may take before the sweep goes on without
// it: a function that hangs must not keep the feeds behind it unchecked.
const RECHECK_DEADLINE = 5_000;
// The looks a recheck asks for that may say nothing — a function that threw
// or hung, a 408, a 429, a 5xx — before what they ask about ends 403: the
// owner's word, a right nobody could confirm after a recheck is not kept.
const RECHECK_ATTEMPTS = 3;
// The first line of a kind in this long is a warning, the rest debug.
const LOUD_INTERVAL = 10_000;

const EMPTY_LEVELS = Object.freeze([]);
// The longest delay a timer holds.
const MAX_TIMER = 2 ** 31 - 1;
const ENABLED = normalizeAuth(true, 'procedure', 'auth');
const DISABLED = normalizeAuth(false, 'procedure', 'auth');

const refusal = (code, reason, cause = undefined) => {
  const message = code === 401 ? 'Unauthenticated' : 'Forbidden';
  const options = { code, details: { reason }, expose: true };
  if (cause !== undefined) options.cause = cause;
  return new WrpcError(message, options);
};

// The store could not be asked: retryable, and the server's doing, not the
// caller's — never a 401 that would make a client refresh or sign out.
// Known by the refusal itself, not its text: a store that could not be asked
// counts no attempt of a recheck's (`#owe`).
const STORE_DOWN = new WeakSet();
const unavailable = () => {
  const error = new WrpcError('Session store unavailable', { code: 503, expose: true });
  STORE_DOWN.add(error);
  return error;
};

const isThenable = (value) => value !== null && typeof value === 'object' && typeof value.then === 'function';

const isExpired = (principal, now) => {
  const expiresAt = principal?.expiresAt;
  return typeof expiresAt === 'number' && expiresAt <= now;
};

// Whose identity an invocation runs under, and what the gate knows of it.
// One per connection session (replaced with the session object: a sign-in, a
// renewal) and one per credential a connection presented.
const createState = (session, credential, checkedAt, own = false) => ({
  // The token itself where no session of the connection says who it is: a
  // packet's credential, or a connection token the store does not know.
  credential,
  session,
  // Whether it is the connection's own — its session's, or the token it came
  // with — rather than a packet's: what a sign-in on the connection replaces.
  own,
  // Who it stands for: the session's state — the live object, so a fresher
  // row is a fresher principal — or null until a function says.
  principal: session?.state ?? null,
  // What the gate last admitted for it — a function's principal, where one
  // runs: what a revocation by subject matches beside the session's own.
  admitted: null,
  // The `authenticate` functions that last said who it is: what a watch of
  // an invocation no level admitted asks again where the host has none.
  vouched: null,
  // Why it is nobody's any more on this connection, for good: 'revoked', or
  // 'expired' for a token that was renewed; null while nothing said so.
  lost: null,
  // When the store last vouched for it; 0 when it was never asked.
  checkedAt,
  // How many times its row was asked for NOW (a recheck), and of which of
  // those times the last read that came back began after: a read already
  // on its way when the row changed says nothing of the change.
  wanted: 0,
  known: 0,
  // The last store read failed, how many did in a row, and when the next is.
  failed: false,
  failures: 0,
  retryAt: 0,
  // The read in flight, shared by every call that needs it.
  pending: null,
  // The feeds and watches that run on it: it is not forgotten while there
  // are any.
  feeds: 0,
  // Its token's hash, once a revocation asked (`tokenHashOf`).
  tokenHash: null,
});

// What the gate remembers of one connection, on the connection itself
// (`Client#authState`): a revocation walks every one an instance has, and a
// call reads it every time (bench/revocation.js, bench/auth-gate.js).
const createMemory = () => ({
  // The state of the connection's own session, or of the token it came with.
  own: null,
  // The packet credentials it presented, freshest last (the map is the LRU),
  // and the one presented last.
  states: null,
  latest: null,
  // The credentials that were nobody's in this window, and the ones being
  // asked about now.
  refused: 0,
  since: 0,
  lookups: null,
  // The feeds the gate admitted, and the watches of what outlives a call
  // (`Context#watch`), by the controller each runs under — never by id: a
  // feed opened again under the id of one that is still ending is another
  // feed — and the timer of their next look.
  feeds: null,
  timer: null,
});

// Vouched for when the store was read for it, not when the first gated call
// came: a session restored hours ago is due at once.
const sessionState = (session) => createState(session, null, session.readAt ?? Date.now(), true);

// Why an identity may not go on, whatever the policy: it was revoked, its
// session ended (its own word says how), or it expired.
const overOf = (state, now) => {
  if (state.lost !== null) return state.lost;
  if (state.session?.ended === true) return state.session.endReason ?? 'revoked';
  return isExpired(state.principal, now) ? 'expired' : null;
};

// Why a connection with no session is refused: one it held and that ended, a
// token that was revoked, or one that named nobody.
const missingReason = (client, state) => {
  const over = state === null ? null : overOf(state, 0);
  return over ?? (client.presentedToken === true ? 'invalid' : 'missing');
};

// Whether a state is `subject`'s: by its row, or by what a function admitted.
const isSubjectOf = (state, subject) => state.principal?.id === subject || state.admitted?.id === subject;

const hasFunctions = (policy) => policy.identity === 'call' && policy.authenticate.length > 0;

// What of `revalidate` a feed lives by: a value is not a call, so `'call'`
// is the default interval there.
const intervalOf = (policy) => {
  if (policy.identity !== 'call') return 0;
  return policy.revalidate === 'call' ? DEFAULT_REVALIDATE : policy.revalidate;
};

// A packet credential is a string a header could carry: what the store is
// asked with, and what a function verifies. Counted in characters — a
// token is ASCII.
const isCredential = (value, max) => typeof value === 'string' && value.length > 0 && value.length <= max;

const badCredential = () => new WrpcError('Invalid credential', { code: 400, expose: true });
const tooManyRefused = () => new WrpcError('Too many refused credentials', { code: 429, expose: true });

// A thrown error with a wrpc status is the function's own answer; anything
// else is a bug or an outage of the application's, and goes up as one.
const codedOrThrow = (error) => {
  if (typeof error?.code === 'number') return error;
  throw error;
};

// Whether a second look at a running feed settled it. Only a definite answer
// ends one — the client does not open it again after a 403 — so a function
// that threw (a 403 with its cause), a 408, a 429 and a 5xx leave it running
// for the next look.
const isFinal = ({ code, cause }) => cause === undefined && code >= 400 && code < 500 && code !== 408 && code !== 429;

const LATE = Symbol('late');

// Settles with `promise`, or with LATE once `ms` passed.
const within = (promise, ms) => {
  let timer = null;
  const late = new Promise((resolve) => {
    timer = setTimeout(resolve, ms, LATE);
    if (typeof timer.unref === 'function') timer.unref();
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
};

class AuthGate {
  #levels;
  // Router -> Procedure -> effective policy, or null where it is disabled:
  // resolved once per procedure, read once per call.
  #policies = new WeakMap();
  // A router level as written -> checked: one router or unit level stands
  // above many procedures, and is checked once.
  #patches = new WeakMap();

  // The host's SessionManager, what `revalidate` asks; null on a host
  // without a store (a peer host), where there is nothing to re-read.
  #sessions = null;
  // The policy a watch of an invocation no level admitted lives by
  // (`#identityPolicy`), made on the first one — and, by the functions that
  // vouched for a state where the host has none, the ones it borrows.
  #identity = null;
  #borrowed = new WeakMap();
  // When the last loud line of a recheck's undecided look was said.
  #said = 0;

  // `parent`: the gate of the server a host level stands under (a broker
  // binding): its level goes on top of this one, and its server fields hold.
  constructor(options, { level = 'server', label = 'auth', sessions = null, parent = null } = {}) {
    this.#sessions = sessions;
    const patch = normalizeAuth(options, level, label);
    const own = patch === null ? EMPTY_LEVELS : [patch];
    this.#levels = Object.freeze(parent === null ? own : parent.levels.concat(own));
    this.challenge = patch?.challenge ?? parent?.challenge ?? null;
    this.revocation = patch?.revocation ?? parent?.revocation ?? 'broadcast';
    this.maxCredentialBytes = patch?.maxCredentialBytes ?? parent?.maxCredentialBytes ?? DEFAULT_MAX_CREDENTIAL;
  }

  /** The levels this gate puts on top of a router's, top first. */
  get levels() {
    return this.#levels;
  }

  /**
   * Checks every level `router` holds, up front: a bad `auth` anywhere is a
   * ConfigError when the host is built, not on the first call to it.
   */
  prepare(router) {
    for (const entry of router.authLevels()) {
      for (let i = 0; i < entry.levels.length; i++) this.#patch(entry.levels[i]);
    }
    return this;
  }

  /** The effective policy of `proc` in `router` with this host's level on top, or null when it is off. */
  policyFor(router, proc) {
    let byProc = this.#policies.get(router);
    if (byProc === undefined) {
      byProc = new WeakMap();
      this.#policies.set(router, byProc);
    }
    const cached = byProc.get(proc);
    if (cached !== undefined) return cached;
    const effective = this.#resolve(router, proc);
    const policy = effective.enabled ? effective : null;
    byProc.set(proc, policy);
    return policy;
  }

  /** The effective `auth.authz` of `proc`, on or off: what introspection carries under `authz: true`. */
  authzOf(router, proc) {
    return this.#resolve(router, proc).authz;
  }

  /** Refuses an effective `authz` introspection could not send as JSON, naming the procedure. */
  checkAuthz(router) {
    for (const entry of router.authLevels()) {
      const { authz } = resolveAuth(this.#patchesOf(entry.levels));
      if (authz !== undefined && !isJsonValue(authz)) {
        throw new ConfigError(`Router: ${entry.label} auth.authz must be JSON to travel through introspection`);
      }
    }
  }

  #resolve(router, proc) {
    return resolveAuth(this.#levels.concat(this.#patchesOf(router.authFor(proc))));
  }

  #patchesOf(levels) {
    const patches = [];
    for (let i = 0; i < levels.length; i++) patches.push(this.#patch(levels[i]));
    return patches;
  }

  #patch(entry) {
    if (entry.value === true) return ENABLED;
    if (entry.value === false) return DISABLED;
    let patch = this.#patches.get(entry);
    if (patch === undefined) {
      patch = normalizeAuth(entry.value, entry.level, entry.label);
      this.#patches.set(entry, patch);
    }
    return patch;
  }

  /**
   * Admits one invocation under `policy`: null when it may run, else the
   * refusal to answer with (401 / 403 / 429 / 503, or a function's own coded
   * error). Synchronous while nothing needs waiting for — an identity read
   * lately, and functions that answer at once — a promise of the same
   * otherwise. A packet that brought its own credential is checked by it
   * alone: the connection's session is not this call's.
   */
  check(client, context, policy, credential = null) {
    if (credential !== null && credential !== undefined) {
      if (!isCredential(credential, this.maxCredentialBytes)) return badCredential();
      return this.#checkCredential(client, context, policy, credential);
    }
    const state = this.#connectionState(client);
    if (!client.session && !(state !== null && state.credential !== null && hasFunctions(policy))) {
      if (client.sessionUnavailable === true) return unavailable();
      return refusal(401, missingReason(client, state));
    }
    return this.#admit(client, context, policy, state);
  }

  /**
   * The same admission for a principal another node of the cluster asserted
   * (an ask `{ as }`), under this gate's levels and the responder's: its
   * `expiresAt`, the `authenticate` functions — handed neither a session nor
   * a credential: the node vouched for the caller, and its envelope is
   * signed — then the `authorize` ones. Settles with the refusal, or null
   * and the principal on `context.principal`.
   */
  async admitPrincipal(log, context, principal, auth) {
    const policy = resolveAuth(auth === null ? this.#levels : this.#levels.concat(auth));
    if (principal === null || typeof principal !== 'object') return refusal(401, 'missing');
    const state = createState(null, null, Date.now());
    state.principal = principal;
    return await this.#admit({ log, transportKind: 'cluster' }, context, policy, state);
  }

  // The state of the connection itself: its session's — made again when the
  // session object is another one (a sign-in, a renewal) — or that of the
  // token it presented and the store does not know, for a function to judge.
  #connectionState(client) {
    const memory = (client.authState ??= createMemory());
    const { session } = client;
    const state = memory.own;
    if (session !== null && session !== undefined) {
      if (state !== null && state.session === session) return state;
      memory.own = sessionState(session);
    } else if (client.unknownToken !== null && client.unknownToken !== undefined) {
      if (state !== null && state.credential !== null) return state;
      memory.own = createState(null, client.unknownToken, Date.now(), true);
    }
    return memory.own;
  }

  // Whether the store is to be read before this invocation: 'now', 'owed'
  // when the policy asks for a fresh row and the store cannot be asked, or
  // null. What a request presented was read from the store for this very
  // request, so it is never read twice.
  #readDue(client, policy, state, now) {
    if (this.#sessions === null) return null;
    const { session, credential } = state;
    if (session === null) {
      // A principal another node asserted, and a connection token the store
      // does not know — asked about when the connection came.
      if (credential === null || state === client.authState.own) return null;
      if (state.failed) return now >= state.retryAt ? 'now' : null;
      return now - state.checkedAt >= MISS_AGE ? 'now' : null;
    }
    // A session the store never held (a host's pseudo-session, a peer link's
    // identity: no `end`) has nothing to read.
    if (typeof session.end !== 'function') return null;
    if (policy.identity !== 'call' || client.transportKind === 'http') return null;
    const rested = Math.max(state.retryAt, this.#sessions.retryAt);
    // Asked for now, whatever `revalidate` says, `0` included; a store that
    // is resting is asked once it may be, and the row in hand stands.
    if (state.known !== state.wanted) return now >= rested ? 'now' : null;
    const { revalidate } = policy;
    if (revalidate === 'call') return now >= rested ? 'now' : 'owed';
    if (!(revalidate > 0) || now < rested) return null;
    return state.failed || now - state.checkedAt >= revalidate ? 'now' : null;
  }

  // The admission: identity, then rights.
  #admit(client, context, policy, state) {
    const now = Date.now();
    const over = overOf(state, now);
    if (over !== null) return refusal(401, over);
    const due = this.#readDue(client, policy, state, now);
    if (due === 'owed') return unavailable();
    // Nobody is known behind a credential whose read failed: said as such.
    const blind = state.failed && state.session === null;
    if (due === 'now' || blind || hasFunctions(policy)) {
      return this.#identify(client, context, policy, state, due === 'now');
    }
    return this.#named(client, context, policy, state, state.principal);
  }

  async #identify(client, context, policy, state, read) {
    if (read) {
      await this.#read(client, state);
      // A recheck came while that read was on its way: the read it asks for
      // is the one that counts.
      while (state.known !== state.wanted && !state.failed) await this.#read(client, state);
      const over = overOf(state, Date.now());
      if (over !== null) return refusal(401, over);
    }
    const functions = hasFunctions(policy) ? policy.authenticate : EMPTY_LEVELS;
    // A store that could not be asked is the server's to answer for — unless
    // a function decides who the credential is without it (a JWT).
    const blind = state.session === null || policy.revalidate === 'call';
    if (state.failed && blind && !(state.credential !== null && functions.length > 0)) return unavailable();
    let { principal } = state;
    const { session, credential } = state;
    try {
      for (let i = 0; i < functions.length; i++) {
        principal = await functions[i](context, { session, credential, principal });
        if (principal === null || typeof principal !== 'object') return refusal(401, 'invalid');
      }
    } catch (error) {
      return codedOrThrow(error);
    }
    // Revoked, or ended, while a function was asked.
    const over = isExpired(principal, Date.now()) ? 'expired' : overOf(state, Date.now());
    if (over !== null) return refusal(401, over);
    if (functions.length > 0) state.vouched = functions;
    return this.#named(client, context, policy, state, principal);
  }

  #named(client, context, policy, state, principal) {
    // A host's session with no state is somebody, if nobody in particular.
    if (principal === null && state.session === null) return refusal(401, 'invalid');
    state.admitted = principal;
    context.principal = principal;
    // Who it was admitted as, for what outlives it (`Context#watch`): read
    // after an await, the connection's session may be another caller's.
    context.admission = state;
    return this.#authorize(client, context, policy, state, 0);
  }

  // Every authorizer in turn, with no promise for the ones that answer at
  // once: a synchronous `authorize` costs its own call and nothing else
  // (bench/auth-gate.js). Anything but `true` denies: a policy that forgot
  // to return has not allowed either.
  #authorize(client, context, policy, state, from) {
    const { authorize, authz } = policy;
    for (let i = from; i < authorize.length; i++) {
      let allowed = false;
      try {
        allowed = authorize[i](context, context.principal, authz);
      } catch (error) {
        return this.#denied(client, context, error);
      }
      if (isThenable(allowed)) return this.#authorized(client, context, policy, state, allowed, i);
      if (allowed !== true) return refusal(403, 'forbidden');
    }
    return null;
  }

  async #authorized(client, context, policy, state, pending, index) {
    try {
      if ((await pending) !== true) return refusal(403, 'forbidden');
    } catch (error) {
      return this.#denied(client, context, error);
    }
    const over = overOf(state, Date.now());
    if (over !== null) return refusal(401, over);
    return this.#authorize(client, context, policy, state, index + 1);
  }

  #denied(client, context, error) {
    if (typeof error?.code === 'number') return error;
    // Fail closed: a policy that could not decide has not allowed.
    client.log.warn({ event: 'auth.authorize.failed', err: error, method: context.method });
    return refusal(403, 'forbidden', error);
  }

  // Asks the store about a state — one read at a time, every call that finds
  // it due meanwhile waiting for that one. A session it has answered for is
  // read again in place; a credential is looked up. A store that could not
  // be asked leaves what is known, and is asked again after a growing wait.
  #read(client, state) {
    const { wanted } = state;
    state.pending ??= (state.session === null ? this.#lookup(client, state) : this.#reread(state)).then(
      () => {
        state.known = wanted;
        state.pending = null;
        state.failed = false;
        state.failures = 0;
        state.retryAt = 0;
      },
      (error) => {
        state.pending = null;
        state.failed = true;
        state.failures++;
        const retryIn = Math.min(RETRY_MAX, RETRY_BASE * 2 ** (state.failures - 1));
        state.retryAt = Date.now() + retryIn;
        // A re-read that failed is the session manager's to count and say.
        if (state.session !== null) return;
        const level = state.failures === 1 ? 'warn' : 'debug';
        client.log[level]({ event: 'session.revalidate', err: error, failures: state.failures, retryIn });
      },
    );
    return state.pending;
  }

  async #reread(state) {
    await this.#sessions.revalidate(state.session);
    state.checkedAt = state.session.readAt;
  }

  async #lookup(client, state) {
    const session = await this.#sessions.lookup(state.credential);
    state.checkedAt = Date.now();
    if (session === null) return;
    // Revoked while the store was asked: its answer is from before.
    if (state.lost !== null) return void session.end(state.lost);
    state.session = session;
    state.principal = session.state;
    state.checkedAt = session.readAt;
    session.onEnd((reason) => this.#endFeeds(client, state, reason));
  }

  // Packet credentials

  // What a credential stands for on this connection. The one presented last
  // is found without touching the map: a connection sends one credential with
  // every packet.
  #stateOf(client, credential) {
    const memory = (client.authState ??= createMemory());
    if (memory.latest !== null && memory.latest.credential === credential) return memory.latest;
    const states = (memory.states ??= new Map());
    let state = states.get(credential);
    if (state === undefined) state = createState(null, credential, this.#sessions === null ? Date.now() : 0);
    else states.delete(credential);
    states.set(credential, state);
    memory.latest = state;
    if (states.size > MAX_CREDENTIALS) this.#forget(states);
    return state;
  }

  // The oldest credential that is nobody's, else the oldest no feed runs on:
  // one that has a feed is what the gate watches it by, and a revocation
  // finds it here — and what is made up must not push out what is known.
  #forget(states) {
    let oldest = null;
    for (const entry of states) {
      const state = entry[1];
      if (state.feeds > 0 || state.pending !== null) continue;
      if (state.session === null && state.admitted === null && state.checkedAt > 0) {
        oldest = entry[0];
        break;
      }
      oldest ??= entry[0];
    }
    if (oldest !== null) states.delete(oldest);
  }

  #checkCredential(client, context, policy, credential) {
    const state = this.#stateOf(client, credential);
    // Known to be somebody's: nothing to guard.
    if (state.admitted !== null || state.session !== null) return this.#admit(client, context, policy, state);
    return this.#introduce(client, context, policy, client.authState, state);
  }

  // A credential nobody has vouched for yet: a read of the store, or a
  // signature to verify, that whoever opened the connection can drive — so
  // only so many at once, and only so many that turn out to be nobody's.
  async #introduce(client, context, policy, memory, state) {
    const lookups = (memory.lookups ??= new Set());
    while (lookups.size >= MAX_LOOKUPS) await Promise.race(lookups);
    const now = Date.now();
    if (now - memory.since >= REFUSED_WINDOW) {
      memory.since = now;
      memory.refused = 0;
    }
    if (memory.refused >= MAX_REFUSED) return tooManyRefused();
    const admission = Promise.resolve(this.#admit(client, context, policy, state));
    const settled = admission.then(
      () => void lookups.delete(settled),
      () => void lookups.delete(settled),
    );
    lookups.add(settled);
    const refused = await admission;
    if (refused !== null && refused.code === 401) memory.refused++;
    return refused;
  }

  // Feeds

  /**
   * Keeps what an invocation admitted under the gate for as long as it runs —
   * a subscription, or a watch of a call (`Context#watch`): it is ended with
   * a 401 — `expired` when its principal's `expiresAt` passes or its row is
   * gone, `revoked` when its session is ended — and once per `revalidate` it
   * takes the admission a call takes, which a right taken away ends with a
   * 403. One timer per connection. Under `policy` null nothing admitted the
   * invocation (a public procedure, a hook): it follows the connection's own
   * identity under the host's levels and no right — judged at once where
   * nobody had yet and a function can (`judged`, the promise of that word),
   * refused at once where it is over, and left to the close where the
   * connection is nobody. `onAdmitted(principal)` is told every look that
   * passed. Answers the entry it keeps, or null for nothing to watch — the
   * controller aborted where it was refused. `unwatch` when it is over.
   */
  watch(client, controller, policy, context, onAdmitted = null) {
    let state = policy === null ? null : (context.admission ?? null);
    let rule = policy;
    let verdict = null;
    if (state === null) {
      state = this.#ownNow(client);
      if (state === null) return null;
      // The connection's identity is over already — revoked, expired: what
      // would follow it is refused at once, never kept for good.
      const over = overOf(state, Date.now());
      if (over !== null) return this.#refused(controller, refusal(401, over));
      rule = this.#identityPolicy(state);
      // The token the connection came with, that no function has judged yet
      // — a JWT whose first call was public, an `onConnect` hook's context:
      // judged now where a function can, rather than taken for nobody and
      // kept until the close.
      if (state.session === null && state.admitted === null) {
        if (!hasFunctions(rule)) return null;
        verdict = this.#admit(client, context, rule, state);
        if (verdict !== null && !isThenable(verdict)) return this.#refused(controller, verdict);
      }
    }
    const memory = client.authState;
    const principal = context.principal ?? state.admitted ?? state.principal;
    const entry = {
      controller,
      policy: rule,
      context,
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
    const interval = intervalOf(rule);
    // A row is as fresh as its read. A state without one (a JWT, a packet
    // credential a function judged) was judged by its functions in the very
    // admission that gave this invocation, and is not asked again at once.
    const from = policy !== null && state.session === null ? Date.now() : state.checkedAt;
    entry.dueAt = interval > 0 ? from + this.#spread(interval) : Infinity;
    // The connection signed somebody in while the invocation was awaiting:
    // whose that session is, is asked now.
    const current = state.own ? this.#connectionState(client) : state;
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

  // The connection's own state while the connection holds it — its session,
  // or the token it came with — and null for one that is nobody now: nothing
  // was presented, or a logout dropped its session. Such a connection is
  // watched by nothing but its close.
  #ownNow(client) {
    const state = this.#connectionState(client);
    const holds = Boolean(client.session) || (client.unknownToken !== null && client.unknownToken !== undefined);
    return holds ? state : null;
  }

  #refused(controller, refused) {
    controller.abort(refused);
    return null;
  }

  // Who the caller is, by the host's levels, and no right: nothing asked one.
  // Where the host has no function and one of a router's or a unit's vouched
  // for the state (a JWT), those say it again: the host's levels alone would
  // have no principal to give, and the watch ended `401 invalid` at its look.
  #identityPolicy(state) {
    this.#identity ??= Object.freeze({ ...resolveAuth(this.#levels), enabled: true, authorize: EMPTY_LEVELS });
    const functions = state.vouched;
    if (functions === null || hasFunctions(this.#identity)) return this.#identity;
    let policy = this.#borrowed.get(functions);
    if (policy === undefined) {
      policy = Object.freeze({ ...this.#identity, identity: 'call', authenticate: functions });
      this.#borrowed.set(functions, policy);
    }
    return policy;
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
    entry.dueAt = interval > 0 ? Date.now() + this.#spread(interval) : Infinity;
    this.#arm(client, memory);
    // The code that took the watch had no principal to read: this is the first.
    if (entry.onAdmitted !== null) this.#tell(client, entry);
    return true;
  }

  unwatch(client, controller) {
    const entry = client.authState?.feeds?.get(controller);
    if (entry !== undefined) this.#drop(client.authState, entry);
  }

  /**
   * The connection's session was ended — a logout on this connection or on
   * another of the same token, or a row that is gone: the feeds it admitted
   * end now, with that reason. Feeds admitted by a packet credential are
   * that credential's to answer for.
   */
  sessionEnded(client, reason = 'revoked') {
    this.#endFeeds(client, null, reason);
  }

  /**
   * The connection has another session now — its token was renewed, or
   * somebody signed in on it, the token it came with included (a JWT): what
   * the one before admitted goes on under it once it is found to be the same
   * caller's, and ends `expired` otherwise. A packet's credential is its own.
   */
  sessionReplaced(client) {
    const memory = client.authState;
    if (memory === null || memory.feeds === null || memory.feeds.size === 0) return;
    const next = this.#connectionState(client);
    for (const entry of memory.feeds.values()) {
      if (entry.state.own && entry.state !== next) this.#move(entry, next);
    }
    void this.#sweep(client, memory);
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

  // Ends the feeds of one state; of the connection's session with `state` null.
  #endFeeds(client, state, reason) {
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

  // An interval a little short of its length: the feeds of a thousand
  // connections that came back together do not ask the store together.
  #spread(interval) {
    return interval * (0.8 + Math.random() * 0.2);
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
        entry.dueAt = interval > 0 ? now + this.#spread(interval) : Infinity;
        due.push(entry);
      }
    }
    this.#arm(client, memory);
    // One at a time: a connection's feeds share its store read, and an
    // application's functions are asked as one caller would ask them.
    for (let i = 0; i < due.length; i++) {
      const entry = due[i];
      if (!memory.feeds.has(entry.controller) || entry.looking) continue;
      entry.looking = true;
      try {
        await this.#recheck(client, memory, entry);
      } finally {
        entry.looking = false;
      }
    }
    // What a look set while it was being taken — a retry, a recheck that came
    // meanwhile — is armed once the looks are over.
    if (due.length > 0) this.#arm(client, memory);
  }

  // The admission a call takes, for a feed that runs; a row read for this
  // connection within half the interval needs no second read.
  async #recheck(client, memory, entry) {
    const { context, policy, state, subject } = entry;
    const before = context.principal;
    const look = { ...policy, revalidate: intervalOf(policy) / 2 };
    let refused = LATE;
    try {
      refused = await within(Promise.resolve(this.#admit(client, context, look, state)), RECHECK_DEADLINE);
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
    if (entry.owed > 0) {
      if (state.known === state.wanted) entry.owed = 0;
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

  /**
   * Asks about every identity of this connection that is `subject`'s now,
   * rather than at its next `revalidate` (`0` included): its row is read
   * again — a read already on its way does not count — and what it admitted,
   * feeds and watches, takes its admission at once: a right taken away ends
   * it with a 403, a role changed is its principal from here on and its
   * `onAdmitted` is told. Nothing ends because the store failed. Answers how
   * many identities it asked about.
   */
  async recheck(client, subject) {
    if (client.session) this.#connectionState(client);
    const memory = client.authState;
    if (memory === null) return 0;
    const states = this.#statesOf(memory, subject);
    // Settles by RECHECK_DEADLINE whatever hangs: a look that is late by
    // then is owed (`#owe`), and goes on.
    await within(this.#recheckNow(client, memory, subject, states), RECHECK_DEADLINE);
    return states.size;
  }

  /**
   * Whether anything this connection holds is `subject`'s — its session, a
   * credential it presented, what a feed or watch was admitted as: what a
   * recheck is worth asking about. Synchronous, and allocates nothing.
   */
  holds(client, subject) {
    if (client.session?.state?.id === subject) return true;
    const memory = client.authState;
    if (memory === null) return false;
    if (memory.own !== null && isSubjectOf(memory.own, subject)) return true;
    if (memory.states !== null) {
      for (const state of memory.states.values()) if (isSubjectOf(state, subject)) return true;
    }
    if (memory.feeds !== null) {
      for (const entry of memory.feeds.values()) if (entry.principal?.id === subject) return true;
    }
    return false;
  }

  // The states of this connection that are `subject`'s.
  #statesOf(memory, subject) {
    const states = new Set();
    if (memory.own !== null && isSubjectOf(memory.own, subject)) states.add(memory.own);
    if (memory.states !== null) {
      for (const state of memory.states.values()) if (isSubjectOf(state, subject)) states.add(state);
    }
    return states;
  }

  async #recheckNow(client, memory, subject, states) {
    const reads = [];
    for (const state of states) {
      // Only a row is read again: a JWT's functions are asked at its look.
      if (this.#sessions === null || typeof state.session?.end !== 'function') continue;
      state.wanted++;
      reads.push(this.#fresh(client, state));
    }
    await Promise.all(reads);
    if (memory.feeds === null) return;
    // A feed admitted under a policy of its own may run as somebody its
    // state does not name.
    let due = false;
    for (const entry of memory.feeds.values()) {
      if (!states.has(entry.state) && entry.principal?.id !== subject) continue;
      entry.dueAt = 0;
      if (entry.owed === 0) entry.owed = RECHECK_ATTEMPTS;
      due = true;
    }
    if (due) await this.#sweep(client, memory);
  }

  // A row read after now: one on its way began before, and is waited for.
  async #fresh(client, state) {
    if (state.pending !== null) await state.pending;
    if (state.known !== state.wanted) await this.#read(client, state);
  }

  /**
   * Ends what `names(holder, token, id)` names on this connection — its
   * session, the token it presented, the packet credentials — and the feeds
   * they admitted: refused with `reason` from now on on this connection,
   * whatever a later store read or function says. Answers how many it ended.
   */
  revoke(client, names, reason = 'revoked') {
    // Asked twice only of an identity that has two names: the principal a
    // function gave it, and its session's own.
    const named = (holder, token, state) => {
      const admitted = state?.admitted ?? null;
      const principal = state?.principal ?? null;
      if (names(holder, token, principal?.id)) return true;
      return admitted !== null && admitted !== principal && names(holder, token, admitted.id);
    };
    let ended = 0;
    const { session } = client;
    const own = this.#connectionState(client);
    if (session && session.ended !== true) {
      if (named(session, session.token, own)) {
        if (typeof session.end === 'function') session.end(reason);
        else this.sessionEnded(client, reason);
        ended++;
      }
    }
    if (!session && own !== null && own.credential !== null) ended += this.#lose(client, own, named, reason);
    const { states, feeds } = client.authState;
    if (states !== null) {
      for (const state of states.values()) ended += this.#lose(client, state, named, reason);
    }
    // A feed admitted under a policy of its own may run as somebody its
    // state does not name.
    if (feeds === null || feeds.size === 0) return ended;
    for (const entry of Array.from(feeds.values())) {
      const holder = entry.state.session ?? entry.state;
      const token = entry.state.credential ?? entry.state.session?.token;
      if (!names(holder, token, entry.principal?.id)) continue;
      if (this.#finish(client.authState, entry, refusal(401, reason))) void this.#sweep(client, client.authState);
    }
    return ended;
  }

  #lose(client, state, named, reason) {
    if (state.lost === 'revoked' || !named(state, state.credential, state)) return 0;
    state.lost = reason;
    this.#endFeeds(client, state, reason);
    state.session?.end(reason);
    return 1;
  }
}

/** A gate from a host's `auth` option (`true`, `false` or an object of its level). */
const createAuthGate = (options, settings = {}) => new AuthGate(options, settings);

const isAuthGate = (value) =>
  Boolean(value) &&
  typeof value.check === 'function' &&
  typeof value.policyFor === 'function' &&
  typeof value.prepare === 'function';

// What a host does with its `auth` option and its router: a gate when any
// level said something, none when nothing did — the 3.1 path stays. Every
// level of the router is checked here, when the host is built.
const gateFor = (auth, router, settings) => {
  if (isAuthGate(auth)) return auth.prepare(router);
  if ((auth === undefined || auth === null) && router.hasAuth !== true) return null;
  return createAuthGate(auth, settings).prepare(router);
};

module.exports = { createAuthGate, isAuthGate, gateFor };
