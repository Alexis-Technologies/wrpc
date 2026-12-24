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

const { isJsonValue, normalizeAuth, resolveAuth } = require('./policy.js');
const {
  RETRY_BASE,
  refusal,
  unavailable,
  isThenable,
  isExpired,
  createState,
  createGrant,
  rechecksOf,
  createMemory,
  overOf,
  within,
} = require('./states.js');
const { RECHECK_DEADLINE, Watches } = require('./watches.js');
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
// The longest wait before a store that failed is asked again (RETRY_BASE
// doubled per failure).
const RETRY_MAX = 30_000;

const EMPTY_LEVELS = Object.freeze([]);
const ENABLED = normalizeAuth(true, 'procedure', 'auth');
const DISABLED = normalizeAuth(false, 'procedure', 'auth');

// Vouched for when the store was read for it, not when the first gated call
// came: a session restored hours ago is due at once.
const sessionState = (session) => createState(session, null, session.readAt ?? Date.now(), true);

// Why a connection with no session is refused: one it held and that ended, a
// token that was revoked, or one that named nobody.
const missingReason = (client, state) => {
  const over = state === null ? null : overOf(state, 0);
  return over ?? (client.presentedToken === true ? 'invalid' : 'missing');
};

// Whether a state is `subject`'s: by its row, or by what a function admitted.
const isSubjectOf = (state, subject) => state.principal?.id === subject || state.admitted?.id === subject;

const hasFunctions = (policy) => policy.identity === 'call' && policy.authenticate.length > 0;

// A packet credential is a string a header could carry: what the store is
// asked with, and what a function verifies. Counted in characters — a
// token is ASCII.
const isCredential = (value, max) => typeof value === 'string' && value.length > 0 && value.length <= max;

const badCredential = () => new WrpcError('Invalid credential', { code: 400, expose: true });
const tooManyRefused = () => new WrpcError('Too many refused credentials', { code: 429, expose: true });

// A thrown error with a wrpc status is the function's own answer, and null
// for any other: a bug or an outage of the application's.
// Inside a host framework its function says the status in `statusCode`, as
// `codeOf` in src/rpc/errors.js reads it.
const codedOf = (error, context) => {
  if (typeof error?.code === 'number') return error;
  const { statusCode, message, details, expose } = error ?? {};
  const isStatus = Number.isInteger(statusCode) && statusCode >= 400 && statusCode <= 599;
  if (!isStatus || (context.request ?? null) === null) return null;
  return new WrpcError(message, { code: statusCode, details, expose });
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
  // What its admissions keep under watch (src/auth/watches.js).
  #watches;

  // `parent`: the gate of the server a host level stands under (a broker
  // binding): its level goes on top of this one, and its server fields hold.
  constructor(options, { level = 'server', label = 'auth', sessions = null, parent = null } = {}) {
    this.#sessions = sessions;
    this.#watches = new Watches({
      admit: (client, context, policy, state, grant) => this.#again(client, context, policy, state, grant),
      connectionState: (client) => this.#connectionState(client),
    });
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
   * alone: the connection's session is not this call's. `extra`: what a
   * `preAuthorize` reads the args by, before they are parsed (`Extra` in
   * src/lifecycle.js); a policy without one needs none.
   */
  check(client, context, policy, credential = null, extra = null) {
    const waits = policy.afterQueue !== null && (context.procedure?.semaphore ?? null) !== null;
    const grant = policy.asksRights || waits ? createGrant(extra) : null;
    context.grant = grant;
    if (credential !== null && credential !== undefined) {
      if (!isCredential(credential, this.maxCredentialBytes)) return badCredential();
      return this.#checkCredential(client, context, policy, credential, grant);
    }
    const state = this.#connectionState(client);
    if (!client.session && !(state !== null && state.credential !== null && hasFunctions(policy))) {
      if (client.sessionUnavailable === true) return unavailable();
      return refusal(401, missingReason(client, state));
    }
    return this.#admit(client, context, policy, state, grant);
  }

  /**
   * The right to the very thing an admitted invocation names, once its args
   * are parsed and validated (`authorize`): null, a refusal, or a promise of
   * either, as `check` answers. Who the caller is, is asked again only where
   * a recheck came since.
   */
  authorize(client, context, policy, args, extra = null) {
    const { admission: state, grant } = context;
    grant.args = args;
    grant.extra = extra ?? grant.extra;
    if (grant.rechecks !== rechecksOf(client)) return this.#again(client, context, policy, state, grant, true);
    const over = this.#overNow(context, state);
    if (over !== null) return refusal(401, over);
    return this.#allow(client, context, policy, state, grant, 'authorize', 0);
  }

  /**
   * Whether a call that waited in a queue may still run (the policy's
   * `afterQueue`): refused where its session ended meanwhile, and asked again
   * — what it had been asked before it waited — where a recheck came or the
   * right was given too long ago. Answers as `check` does.
   */
  afterQueue(client, context, policy) {
    const { admission: state, grant } = context;
    const { recheck, maxAge } = policy.afterQueue;
    const over = recheck ? this.#overNow(context, state) : null;
    if (over !== null) return refusal(401, over);
    const isChanged = recheck && grant.rechecks !== rechecksOf(client);
    const isOld = maxAge > 0 && Date.now() - grant.at >= maxAge;
    return isChanged || isOld ? this.#again(client, context, policy, state, grant) : null;
  }

  // Why the identity an invocation was admitted as may not go on, now.
  #overNow(context, state) {
    const now = Date.now();
    return overOf(state, now) ?? (isExpired(context.principal, now) ? 'expired' : null);
  }

  /**
   * The same admission for a principal another node of the cluster asserted
   * (an ask `{ as }`), under this gate's levels and the responder's: its
   * `expiresAt`, the `authenticate` functions — handed neither a session nor
   * a credential: the node vouched for the caller, and its envelope is
   * signed — then the `preAuthorize` ones, handed the ask's data by `extra`.
   * Settles with the refusal, or null and the principal on
   * `context.principal`.
   */
  async admitPrincipal(log, context, principal, auth, extra = null) {
    const policy = this.#principalPolicy(auth);
    if (principal === null || typeof principal !== 'object') return refusal(401, 'missing');
    const state = createState(null, null, Date.now());
    state.principal = principal;
    context.grant = createGrant(extra);
    return await this.#admit({ log, transportKind: 'cluster' }, context, policy, state, context.grant);
  }

  /** The right of a principal `admitPrincipal` admitted to what the ask's data names, once that is checked. */
  async authorizePrincipal(log, context, auth, data, extra = null) {
    return await this.authorize({ log, transportKind: 'cluster' }, context, this.#principalPolicy(auth), data, extra);
  }

  #principalPolicy(auth) {
    return resolveAuth(auth === null ? this.#levels : this.#levels.concat(auth));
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

  // The admission again, and behind it the right it had given already: a look
  // at what outlives a call, a call that waited, a recheck that came.
  async #again(client, context, policy, state, grant, isAsked = grant !== null && grant.isAuthorized) {
    const refused = await this.#admit(client, context, policy, state, grant);
    if (refused !== null || !isAsked) return refused;
    return this.#allow(client, context, policy, state, grant, 'authorize', 0);
  }

  // The admission: identity, then the right that needs no parsing.
  #admit(client, context, policy, state, grant) {
    const now = Date.now();
    if (grant !== null) {
      grant.rechecks = rechecksOf(client);
      grant.at = now;
    }
    const over = overOf(state, now);
    if (over !== null) return refusal(401, over);
    const due = this.#readDue(client, policy, state, now);
    if (due === 'owed') return unavailable();
    // Nobody is known behind a credential whose read failed: said as such.
    const blind = state.failed && state.session === null;
    if (due === 'now' || blind || hasFunctions(policy)) {
      return this.#identify(client, context, policy, state, grant, due === 'now');
    }
    return this.#named(client, context, policy, state, grant, state.principal);
  }

  async #identify(client, context, policy, state, grant, read) {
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
      const coded = codedOf(error, context);
      if (coded === null) throw error;
      return coded;
    }
    // Revoked, or ended, while a function was asked.
    const over = isExpired(principal, Date.now()) ? 'expired' : overOf(state, Date.now());
    if (over !== null) return refusal(401, over);
    if (functions.length > 0) state.vouched = functions;
    return this.#named(client, context, policy, state, grant, principal);
  }

  #named(client, context, policy, state, grant, principal) {
    // A host's session with no state is somebody, if nobody in particular.
    if (principal === null && state.session === null) return refusal(401, 'invalid');
    state.admitted = principal;
    context.principal = principal;
    // Who it was admitted as, for what outlives it (`Context#watch`): read
    // after an await, the connection's session may be another caller's.
    context.admission = state;
    return this.#allow(client, context, policy, state, grant, 'preAuthorize', 0);
  }

  // Every function of a right in turn, with no promise for the ones that
  // answer at once: a synchronous one costs its own call and nothing else
  // (bench/auth-gate.js). Anything but `true` denies: a policy that forgot
  // to return has not allowed either. `stage` names the list.
  #allow(client, context, policy, state, grant, stage, from) {
    const functions = policy[stage];
    const { authz } = policy;
    const isLast = stage === 'authorize';
    for (let i = from; i < functions.length; i++) {
      const { principal } = context;
      let allowed = false;
      try {
        if (isLast) allowed = functions[i](context, principal, authz, grant.args, grant.extra);
        else allowed = functions[i](context, principal, authz, grant.extra);
      } catch (error) {
        return this.#denied(client, context, stage, error);
      }
      if (isThenable(allowed)) return this.#allowed(client, context, policy, state, grant, stage, allowed, i);
      if (allowed !== true) return refusal(403, 'forbidden');
    }
    if (isLast) grant.isAuthorized = true;
    return null;
  }

  async #allowed(client, context, policy, state, grant, stage, pending, index) {
    try {
      if ((await pending) !== true) return refusal(403, 'forbidden');
    } catch (error) {
      return this.#denied(client, context, stage, error);
    }
    const over = overOf(state, Date.now());
    if (over !== null) return refusal(401, over);
    return this.#allow(client, context, policy, state, grant, stage, index + 1);
  }

  #denied(client, context, stage, error) {
    const coded = codedOf(error, context);
    if (coded !== null) return coded;
    // Fail closed: a policy that could not decide has not allowed.
    client.log.warn({ event: 'auth.authorize.failed', stage, err: error, method: context.method });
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
    session.onEnd((reason) => this.#watches.end(client, state, reason));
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

  #checkCredential(client, context, policy, credential, grant) {
    const state = this.#stateOf(client, credential);
    // Known to be somebody's: nothing to guard.
    if (state.admitted !== null || state.session !== null) return this.#admit(client, context, policy, state, grant);
    return this.#introduce(client, context, policy, state, grant);
  }

  // A credential nobody has vouched for yet: a read of the store, or a
  // signature to verify, that whoever opened the connection can drive — so
  // only so many at once, and only so many that turn out to be nobody's.
  async #introduce(client, context, policy, state, grant) {
    const memory = client.authState;
    const lookups = (memory.lookups ??= new Set());
    while (lookups.size >= MAX_LOOKUPS) await Promise.race(lookups);
    const now = Date.now();
    if (now - memory.since >= REFUSED_WINDOW) {
      memory.since = now;
      memory.refused = 0;
    }
    if (memory.refused >= MAX_REFUSED) return tooManyRefused();
    const admission = Promise.resolve(this.#admit(client, context, policy, state, grant));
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
  watch(client, controller, policy, context, onAdmitted = null, extra = null) {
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
        verdict = this.#admit(client, context, rule, state, null);
        if (verdict !== null && !isThenable(verdict)) return this.#refused(controller, verdict);
      }
    }
    // A state without a row was judged by its functions in the admission
    // that gave this invocation, just now.
    const fresh = policy !== null && state.session === null;
    // Under what the call was admitted with. A call that is over is not kept
    // for it: `extra` is the little of it that its functions read again.
    let grant = policy === null ? null : (context.grant ?? null);
    const isWhole = policy === null || policy.authorize.length === 0 || grant?.isAuthorized === true;
    if (grant !== null && extra !== null && isWhole) grant = { ...grant, extra };
    const asked = { controller, policy: rule, state, context, grant, onAdmitted, verdict, fresh };
    return this.#watches.keep(client, asked);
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
    this.#identity ??= Object.freeze({
      ...resolveAuth(this.#levels),
      enabled: true,
      asksRights: false,
      preAuthorize: EMPTY_LEVELS,
      authorize: EMPTY_LEVELS,
    });
    const functions = state.vouched;
    if (functions === null || hasFunctions(this.#identity)) return this.#identity;
    let policy = this.#borrowed.get(functions);
    if (policy === undefined) {
      policy = Object.freeze({ ...this.#identity, identity: 'call', authenticate: functions });
      this.#borrowed.set(functions, policy);
    }
    return policy;
  }

  unwatch(client, controller) {
    this.#watches.unwatch(client, controller);
  }

  /**
   * The connection's session was ended — a logout on this connection or on
   * another of the same token, or a row that is gone: the feeds it admitted
   * end now, with that reason. Feeds admitted by a packet credential are
   * that credential's to answer for.
   */
  sessionEnded(client, reason = 'revoked') {
    this.#watches.end(client, null, reason);
  }

  /**
   * The connection has another session now — its token was renewed, or
   * somebody signed in on it, the token it came with included (a JWT): what
   * the one before admitted goes on under it once it is found to be the same
   * caller's, and ends `expired` otherwise. A packet's credential is its own.
   */
  sessionReplaced(client) {
    this.#watches.replaced(client);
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
    memory.rechecks++;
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
    // A feed admitted under a policy of its own may run as somebody its
    // state does not name.
    await this.#watches.recheck(client, memory, subject, states);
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
    const { states } = client.authState;
    if (states !== null) {
      for (const state of states.values()) ended += this.#lose(client, state, named, reason);
    }
    this.#watches.revoke(client, names, reason);
    return ended;
  }

  #lose(client, state, named, reason) {
    if (state.lost === 'revoked' || !named(state, state.credential, state)) return 0;
    state.lost = reason;
    this.#watches.end(client, state, reason);
    state.session?.end(reason);
    return 1;
  }
}

/** A gate from a host's `auth` option (`true`, `false` or an object of its level). */
const createAuthGate = (options, settings = {}) => new AuthGate(options, settings);

const isAuthGate = (value) =>
  Boolean(value) &&
  typeof value.check === 'function' &&
  typeof value.authorize === 'function' &&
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
