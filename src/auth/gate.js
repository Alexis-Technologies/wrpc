'use strict';

// The per-call gate: what a host runs on every call, subscribe and inbound
// event of a procedure whose effective auth policy is enabled — identity
// (401, with a reason) and then rights (403). A host builds one when any
// level of the policy was set; without one, the dispatcher keeps the 3.1
// check (`hasSession`, 403 / 503) byte for byte.
//
// Browser-safe and require-light: a WebRTC PeerHost may be handed one.

const { DEFAULT_REVALIDATE, isJsonValue, normalizeAuth, resolveAuth } = require('./policy.js');
const { ConfigError, WrpcError } = require('../errors.js');

const DEFAULT_MAX_CREDENTIAL = 8192;
// The packet credentials one connection's gate remembers at once: a page
// presents one, a worker proxy one per page behind it. Past it, the oldest
// is looked up again when it comes back.
const MAX_CREDENTIALS = 16;
// A store that failed a revalidation is asked again after a growing wait,
// not on the next call: a store that is down is not hammered by every
// connection at once.
const RETRY_BASE = 1_000;
const RETRY_MAX = 30_000;

const EMPTY_LEVELS = Object.freeze([]);
// The longest delay a timer holds.
const MAX_TIMER = 2 ** 31 - 1;
const ENABLED = normalizeAuth(true, 'procedure', 'auth');
const DISABLED = normalizeAuth(false, 'procedure', 'auth');

const refusal = (code, reason) => {
  const message = code === 401 ? 'Unauthenticated' : 'Forbidden';
  return new WrpcError(message, { code, details: { reason }, expose: true });
};

// The store could not be asked: retryable, and the server's doing, not the
// caller's — never a 401 that would make a client refresh or sign out.
const unavailable = () => new WrpcError('Session store unavailable', { code: 503, expose: true });

const isExpired = (principal, now) => {
  const expiresAt = principal?.expiresAt;
  return typeof expiresAt === 'number' && expiresAt <= now;
};

// What the gate remembers of one connection's session: the principal it
// stands for, when the store last vouched for it, and a store failure's
// backoff. Replaced whenever the connection's session object changes (a
// sign-in, a refresh, a revalidation that read a fresher row).
const createState = (session, principal, now) => ({
  session,
  principal,
  checkedAt: now,
  failures: 0,
  retryAt: 0,
  pending: null,
  // Why the connection has no session any more, when the gate saw it go.
  lost: null,
  // Whether the last store read failed (the backoff runs meanwhile).
  failed: false,
  // What the gate last admitted for it — a function's principal, where one
  // runs: what a revocation by subject matches.
  admitted: null,
});

// The connection principal is the session's state unless a function says
// otherwise per call. Vouched for when the store was read for it, not when
// the first gated call came: a session restored hours ago is due at once.
const stateFor = (session, now) => createState(session, session.state ?? null, session.readAt ?? now);

// Why a session is over: its own word (a logout and a revocation say
// 'revoked', a row that is gone 'expired').
const endReasonOf = (session) => session.endReason ?? 'revoked';

// Why a connection with no session is refused: what the gate saw happen to
// it (a row gone at a revalidation), a session it held and that ended — a
// logout on this very connection — or a token that named none.
const missingReason = (client, state) => {
  if (state?.lost) return state.lost;
  if (state?.session?.ended === true) return endReasonOf(state.session);
  return client.presentedToken === true ? 'invalid' : 'missing';
};

const revalidateDue = (revalidate, state, now) => {
  if (now < state.retryAt) return false;
  if (revalidate === 'call') return true;
  return revalidate > 0 && now - state.checkedAt >= revalidate;
};

// A packet credential is a string a header could carry: what the store is
// asked with, and what a function verifies. Counted in characters — a
// token is ASCII.
const isCredential = (value, max) => typeof value === 'string' && value.length > 0 && value.length <= max;

const badCredential = () => new WrpcError('Invalid credential', { code: 400, expose: true });

// A thrown error with a wrpc status is the function's own answer; anything
// else is a bug or an outage of the application's, and goes up as one.
const codedOrThrow = (error) => {
  if (typeof error?.code === 'number') return error;
  throw error;
};

class AuthGate {
  #levels;
  // Router -> Procedure -> effective policy, or null where it is disabled:
  // resolved once per procedure, read once per call.
  #policies = new WeakMap();
  // Client -> Map(credential -> state): what each connection's packet
  // credentials stand for, read again on the policy's `revalidate`.
  #credentials = new WeakMap();
  // Client -> { subscriptions: Map(id -> entry), timer }: the feeds this gate
  // admitted and keeps checking for as long as they run.
  #watches = new WeakMap();
  // A router level as written -> checked: one router or unit level stands
  // above many procedures, and is checked once.
  #patches = new WeakMap();

  // The host's SessionManager, what `revalidate` asks; null on a host
  // without a store (a peer host), where there is nothing to re-read.
  #sessions = null;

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
   * refusal to answer with (401 / 403 / 503, or a function's own coded
   * error). Synchronous while nothing needs waiting for — a cached
   * principal and no functions — a promise of the same otherwise.
   */
  check(client, context, policy, credential = null) {
    // A packet that brought its own credential is checked by it alone: the
    // connection's session is not this call's.
    if (credential !== null && credential !== undefined) {
      return this.#checkCredential(client, context, policy, credential);
    }
    const session = client.session;
    const state = client.authState;
    if (session === null || session === undefined) {
      if (client.sessionUnavailable === true) return unavailable();
      return refusal(401, missingReason(client, state));
    }
    if (session.ended === true) return refusal(401, endReasonOf(session));
    const now = Date.now();
    const current = state !== null && state.session === session ? state : stateFor(session, now);
    if (current !== state) client.authState = current;
    if (isExpired(current.principal, now)) return refusal(401, 'expired');
    const byCall = policy.identity === 'call';
    // A request's session was read from the store for this very request.
    const revalidate = byCall && client.transportKind !== 'http' && this.#due(policy.revalidate, current, now);
    if (!revalidate && byCall && this.#owed(client, policy, current, now)) return unavailable();
    const authenticate = byCall && policy.authenticate.length > 0;
    if (!revalidate && !authenticate && policy.authorize.length === 0) {
      context.principal = current.principal;
      return null;
    }
    return this.#admit(client, context, policy, current, revalidate);
  }

  // Whether a session is to be read again: never while the store is being
  // rested after a run of failures, whoever's they were.
  #due(revalidate, state, now) {
    return now >= (this.#sessions?.retryAt ?? 0) && revalidateDue(revalidate, state, now);
  }

  // A call that asks for a fresh row while the store cannot be asked.
  #owed(client, policy, state, now) {
    if (policy.revalidate !== 'call' || client.transportKind === 'http') return false;
    return now < Math.max(state.retryAt, this.#sessions?.retryAt ?? 0);
  }

  /**
   * Keeps an admitted subscription under the gate for as long as it runs: it
   * is ended with a 401 — `expired` when its principal's `expiresAt` passes
   * or a revalidation finds its row gone, `revoked` when its session is
   * ended — checked by one timer per connection. `'call'` revalidates a feed
   * at the default interval: a value is not a call. `unwatch` when it ends.
   */
  watch(client, id, controller, policy, credential, principal) {
    let watch = this.#watches.get(client);
    if (watch === undefined) {
      watch = { subscriptions: new Map(), timer: null };
      this.#watches.set(client, watch);
    }
    watch.subscriptions.set(id, { controller, policy, credential: credential ?? null, principal });
    this.#arm(client, watch);
  }

  unwatch(client, id) {
    const watch = this.#watches.get(client);
    if (watch === undefined || !watch.subscriptions.delete(id)) return;
    if (watch.subscriptions.size === 0) {
      clearTimeout(watch.timer);
      watch.timer = null;
    }
  }

  /**
   * The connection's session was ended — a logout on this connection or on
   * another of the same token, or a row that is gone: the feeds it admitted
   * end now, with that reason.
   * Feeds admitted by a packet credential are that credential's to answer for.
   */
  sessionEnded(client, reason = 'revoked') {
    const watch = this.#watches.get(client);
    if (watch === undefined) return;
    const entries = Array.from(watch.subscriptions.values());
    for (let i = 0; i < entries.length; i++) {
      if (entries[i].credential === null) entries[i].controller.abort(refusal(401, reason));
    }
  }

  // One timer per connection, at the soonest moment one of its feeds must
  // be looked at again.
  #arm(client, watch) {
    clearTimeout(watch.timer);
    watch.timer = null;
    let at = Infinity;
    for (const entry of watch.subscriptions.values()) at = Math.min(at, this.#dueAt(client, entry));
    if (at === Infinity) return;
    const delay = Math.min(MAX_TIMER, Math.max(0, at - Date.now()));
    watch.timer = setTimeout(() => void this.#sweep(client, watch), delay);
    if (typeof watch.timer.unref === 'function') watch.timer.unref();
  }

  #dueAt(client, entry) {
    const state = entry.credential === null ? client.authState : this.#peek(client, entry.credential);
    let at = Infinity;
    const expiresAt = entry.principal?.expiresAt;
    if (typeof expiresAt === 'number') at = expiresAt;
    const ownExpiry = state?.principal?.expiresAt;
    if (typeof ownExpiry === 'number') at = Math.min(at, ownExpiry);
    const { identity, revalidate } = entry.policy;
    const interval = revalidate === 'call' ? DEFAULT_REVALIDATE : revalidate;
    if (state !== null && state !== undefined && identity === 'call' && interval > 0) {
      at = Math.min(at, Math.max(state.retryAt, this.#sessions?.retryAt ?? 0, state.checkedAt + interval));
    }
    return at;
  }

  async #sweep(client, watch) {
    watch.timer = null;
    const entries = Array.from(watch.subscriptions.values());
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      let refused = null;
      try {
        refused = await this.#recheck(client, entry);
      } catch (error) {
        // A store failure is caught where it happens (and the feed goes on);
        // this is anything else, and the timer must outlive it.
        client.log.error({ event: 'auth.watch', err: error });
      }
      if (refused !== null) entry.controller.abort(refused);
    }
    if (watch.subscriptions.size > 0) this.#arm(client, watch);
  }

  // Whether a running feed may go on: null, or the 401 that ends it.
  async #recheck(client, entry) {
    if (isExpired(entry.principal, Date.now())) return refusal(401, 'expired');
    const due = (state) =>
      entry.policy.identity === 'call' &&
      this.#due(entry.policy.revalidate === 'call' ? DEFAULT_REVALIDATE : entry.policy.revalidate, state, Date.now());
    if (entry.credential !== null) {
      let state = this.#peek(client, entry.credential);
      if (state === null || due(state)) state = await this.#lookup(client, entry.credential, state);
      if (state.lost === 'revoked' || state.session?.ended === true) return refusal(401, 'revoked');
      if (state.failed) return null;
      if (state.session === null && state.lost !== null) return refusal(401, state.lost);
      return isExpired(state.principal, Date.now()) ? refusal(401, 'expired') : null;
    }
    const session = client.session;
    if (session === null || session === undefined) return refusal(401, client.authState?.lost ?? 'revoked');
    if (session.ended === true) return refusal(401, endReasonOf(session));
    let state = client.authState;
    if (state === null || state.session !== session) {
      state = stateFor(session, Date.now());
      client.authState = state;
    }
    if (due(state) && (await this.#revalidate(client, state)) === 'gone') return refusal(401, endReasonOf(session));
    return isExpired(client.authState?.principal, Date.now()) ? refusal(401, 'expired') : null;
  }

  // What a credential stands for on this connection, without marking it used.
  #peek(client, credential) {
    return this.#credentials.get(client)?.get(credential) ?? null;
  }

  /**
   * Ends the packet credentials of this connection that `match(credential,
   * principal)` names — a revocation: refused `401 revoked` from now on on
   * this connection (whatever a later store read or function says), and the
   * feeds they admitted end.
   */
  revokeCredentials(client, match) {
    const states = this.#credentials.get(client);
    if (states === undefined) return;
    const revoked = new Set();
    for (const entry of states) {
      const state = entry[1];
      if (state.lost === 'revoked' || !match(entry[0], state.admitted ?? state.principal)) continue;
      state.session?.end?.('revoked');
      state.lost = 'revoked';
      revoked.add(entry[0]);
    }
    const watch = this.#watches.get(client);
    if (revoked.size === 0 || watch === undefined) return;
    const entries = Array.from(watch.subscriptions.values());
    for (let i = 0; i < entries.length; i++) {
      if (revoked.has(entries[i].credential)) entries[i].controller.abort(refusal(401, 'revoked'));
    }
  }

  #checkCredential(client, context, policy, credential) {
    if (!isCredential(credential, this.maxCredentialBytes)) return badCredential();
    const state = this.#cached(client, credential);
    const now = Date.now();
    const settled =
      state !== null &&
      state.pending === null &&
      !state.failed &&
      state.lost === null &&
      state.principal !== null &&
      state.session?.ended !== true &&
      !isExpired(state.principal, now);
    const byCall = policy.identity === 'call';
    const due = byCall && (policy.authenticate.length > 0 || (settled && revalidateDue(policy.revalidate, state, now)));
    if (settled && !due && policy.authorize.length === 0) {
      context.principal = state.principal;
      return null;
    }
    return this.#admitCredential(client, context, policy, credential);
  }

  async #admitCredential(client, context, policy, credential) {
    let state = this.#cached(client, credential);
    if (state?.lost === 'revoked') return refusal(401, 'revoked');
    const byCall = policy.identity === 'call';
    const now = Date.now();
    // A read that failed is tried again once its wait is over, whatever the
    // policy's interval — `revalidate: 0` included, or a credential first
    // met during an outage would be answered 503 for good.
    const retry = state !== null && state.failed && now >= state.retryAt;
    if (state === null || retry || (byCall && revalidateDue(policy.revalidate, state, now))) {
      state = await this.#lookup(client, credential, state);
    }
    const functions = byCall && policy.authenticate.length > 0;
    // A store that could not be asked is the server's to answer for — unless
    // a function decides who the credential is without it (a JWT).
    const blind = state.session === null || policy.revalidate === 'call';
    if (state.failed && blind && !functions) return unavailable();
    if (state.session?.ended === true) return refusal(401, 'revoked');
    let principal = state.principal;
    if (functions) {
      const session = state.session;
      try {
        for (let i = 0; i < policy.authenticate.length; i++) {
          principal = await policy.authenticate[i](context, { session, credential, principal });
          if (principal === null || typeof principal !== 'object') return refusal(401, 'invalid');
        }
      } catch (error) {
        return codedOrThrow(error);
      }
    }
    if (principal === null) return refusal(401, state.lost ?? 'invalid');
    if (isExpired(principal, Date.now())) return refusal(401, 'expired');
    state.admitted = principal;
    context.principal = principal;
    return this.#authorize(client, context, policy, principal);
  }

  // What a packet credential stood for when this connection last presented
  // it, freshest last (the map is the LRU), or null.
  #cached(client, credential) {
    const states = this.#credentials.get(client);
    const state = states?.get(credential);
    if (state === undefined) return null;
    states.delete(credential);
    states.set(credential, state);
    return state;
  }

  #remember(client, credential, state) {
    let states = this.#credentials.get(client);
    if (states === undefined) {
      states = new Map();
      this.#credentials.set(client, states);
    }
    states.set(credential, state);
    if (states.size > MAX_CREDENTIALS) states.delete(states.keys().next().value);
    return state;
  }

  // Asks the store what a packet credential is — once per connection at a
  // time, every call that finds it due waiting for that one read. A store
  // that throws leaves what the credential stood for, and is asked again
  // after the same growing wait a connection's revalidation takes.
  #lookup(client, credential, state) {
    const current = state ?? this.#remember(client, credential, createState(null, null, 0));
    if (current.pending !== null) return current.pending;
    const known = state !== null && state.session !== null;
    current.pending = this.#restore(credential).then(
      (session) => {
        current.pending = null;
        current.session = session;
        current.principal = session?.state ?? null;
        current.checkedAt = Date.now();
        current.failures = 0;
        current.retryAt = 0;
        current.failed = false;
        // A row that was there and is gone expired; one that never was is
        // invalid; one this connection saw revoked stays so.
        if (current.lost !== 'revoked') current.lost = known && session === null ? 'expired' : null;
        return current;
      },
      (error) => {
        current.pending = null;
        this.#failed(client, current, error);
        current.failed = true;
        return current;
      },
    );
    return current.pending;
  }

  #restore(credential) {
    if (this.#sessions === null) return Promise.resolve(null);
    return Promise.resolve().then(() => this.#sessions.lookup(credential));
  }

  // One failed store read: the next one for this state waits longer.
  #wait(state) {
    state.failures++;
    const wait = Math.min(RETRY_MAX, RETRY_BASE * 2 ** (state.failures - 1));
    state.retryAt = Date.now() + wait;
    return wait;
  }

  // A packet credential's read that failed: said at the first of a run (the
  // re-reads of sessions the store has answered for are SessionManager's to
  // count and to say).
  #failed(client, state, error) {
    const retryIn = this.#wait(state);
    const level = state.failures === 1 ? 'warn' : 'debug';
    client.log[level]({ event: 'session.revalidate', err: error, failures: state.failures, retryIn });
  }

  async #admit(client, context, policy, state, revalidate) {
    let current = state;
    if (revalidate) {
      const outcome = await this.#revalidate(client, current);
      if (outcome === 'gone') return refusal(401, endReasonOf(state.session));
      if (outcome === 'failed' && policy.revalidate === 'call') return unavailable();
      current = client.authState;
    }
    let principal = current.principal;
    if (policy.identity === 'call' && policy.authenticate.length > 0) {
      const session = client.session;
      try {
        for (let i = 0; i < policy.authenticate.length; i++) {
          principal = await policy.authenticate[i](context, { session, credential: null, principal });
          if (principal === null || typeof principal !== 'object') return refusal(401, 'invalid');
        }
      } catch (error) {
        return codedOrThrow(error);
      }
      if (isExpired(principal, Date.now())) return refusal(401, 'expired');
    }
    current.admitted = principal;
    context.principal = principal;
    return this.#authorize(client, context, policy, principal);
  }

  async #authorize(client, context, policy, principal) {
    for (let i = 0; i < policy.authorize.length; i++) {
      let allowed = false;
      try {
        allowed = await policy.authorize[i](context, principal, policy.authz);
      } catch (error) {
        if (typeof error?.code === 'number') return error;
        // Fail closed: a policy that could not decide has not allowed.
        client.log.warn({ event: 'auth.authorize.failed', err: error, method: context.method });
        return refusal(403, 'forbidden');
      }
      // Anything but `true` denies: a policy that forgot to return has not allowed either.
      if (allowed !== true) return refusal(403, 'forbidden');
    }
    return null;
  }

  // Asks the store again for the connection's session — one read per
  // connection at a time, every call that finds it due meanwhile waiting for
  // that one: 'alive' with the fresher state in the session's own object (a
  // role an administrator removed is gone from the next call on), 'gone'
  // once its row is — which ended it — and 'failed' for a store that could
  // not be asked. A session the store never held (a host's pseudo-session, a
  // peer link's identity: no `end`) has nothing to read.
  #revalidate(client, state) {
    if (state.pending !== null) return state.pending;
    const { session } = state;
    if (this.#sessions === null || typeof session?.end !== 'function') {
      state.checkedAt = Date.now();
      return Promise.resolve('alive');
    }
    state.pending = this.#sessions.revalidate(session).then(
      (alive) => {
        state.pending = null;
        state.checkedAt = session.readAt;
        state.failures = 0;
        state.retryAt = 0;
        return alive ? 'alive' : 'gone';
      },
      () => {
        state.pending = null;
        this.#wait(state);
        return 'failed';
      },
    );
    return state.pending;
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
