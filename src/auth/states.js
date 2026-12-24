'use strict';

// What the per-call gate knows of an identity, and the words it refuses with:
// the records the gate (`src/auth/gate.js`) admits by and the watches
// (`src/auth/watches.js`) keep things under, and the helpers both read them
// with. Browser-safe and require-light, like the gate.

const { DEFAULT_REVALIDATE } = require('./policy.js');
const { WrpcError, statusIn } = require('../errors.js');

// A store that failed is asked again after a growing wait, not on the next
// call: a store that is down is not hammered by every connection at once.
const RETRY_BASE = 1_000;
// The longest delay a timer holds.
const MAX_TIMER = 2 ** 31 - 1;

// The first line of a kind in this long is a warning, the rest debug.
const LOUD_INTERVAL = 10_000;

// 401 and 403 are the caller's: who it is, what it may. A 503 is a right that
// could not be asked — its function threw, a database of the application's was
// away: refused all the same, and retryable, where a 403 is for good (a
// client gives the call up, a queue its message).
const REFUSALS = { __proto__: null, 401: 'Unauthenticated', 403: 'Forbidden', 503: 'Authorization unavailable' };
const refusal = (code, reason, cause = undefined) => {
  const message = REFUSALS[code];
  const options = { code, details: { reason }, expose: true };
  if (cause !== undefined) options.cause = cause;
  return new WrpcError(message, options);
};

// The store could not be asked: retryable, and the server's doing, not the
// caller's — never a 401 that would make a client refresh or sign out.
// Known by the refusal itself, not its text: a store that could not be asked
// counts no attempt of a recheck's (`#owe` in src/auth/watches.js).
const STORE_DOWN = new WeakSet();
const unavailable = () => {
  const error = new WrpcError('Session store unavailable', { code: 503, expose: true });
  STORE_DOWN.add(error);
  return error;
};

// A thrown error with a wrpc status is the function's own answer, and null
// for any other: a bug or an outage of the application's.
// Inside a host framework its function says the status in `statusCode`, as
// `codeOf` in src/rpc/errors.js reads it.
const codedOf = (error, context) => {
  if (statusIn(error) !== undefined) return error;
  const { statusCode, message, details, expose } = error ?? {};
  const isStatus = Number.isInteger(statusCode) && statusCode >= 400 && statusCode <= 599;
  if (!isStatus || (context.request ?? null) === null) return null;
  return new WrpcError(message, { code: statusCode, details, expose });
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

// What the rights of one invocation are asked with, kept on its context
// (`Context#grant`) for whoever asks them again — a feed's looks, a watch's:
// `extra` and, for `authorize`, `args` are what its functions are handed
// beside the principal.
const createGrant = (extra) => ({
  extra,
  args: undefined,
  // Whether `authorize` has said yes: it is asked again only then — of a
  // feed that is still being set up it was not asked at all.
  isAuthorized: false,
  // When the last word was given — only where a policy has a `maxAge` — and
  // how many rechecks the connection had heard of when it was asked for: one
  // that came since makes it a word on what may have changed.
  at: 0,
  rechecks: 0,
  // The invocation ended without that yes: nothing is kept for it any more.
  isWithdrawn: false,
  // Of a watch: the grant of the invocation that made it, or null.
  of: null,
});

// The grant of what an invocation leaves behind (`Context#watch`): the args
// and the word of the invocation as they come to be — a hook may watch before
// either is there — under a count of rechecks of its own. A look that shared
// the count would tell a call waiting in its queue that the recheck was heard,
// and the call would run on the right it had before.
const watchedGrant = (grant) => {
  const own = createGrant(null);
  own.of = grant;
  own.at = grant.at;
  own.rechecks = grant.rechecks;
  return own;
};
const followGrant = (grant) => {
  if (grant === null || grant.of === null) return;
  const { extra, args, isAuthorized } = grant.of;
  grant.extra = extra;
  grant.args = args;
  grant.isAuthorized = isAuthorized;
};

const rechecksOf = (client) => client.authState?.rechecks ?? 0;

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
  // How many times this connection was asked about anew (a recheck).
  rechecks: 0,
});

// Why an identity may not go on, whatever the policy: it was revoked, its
// session ended (its own word says how), or it expired.
const overOf = (state, now) => {
  if (state.lost !== null) return state.lost;
  if (state.session?.ended === true) return state.session.endReason ?? 'revoked';
  return isExpired(state.principal, now) ? 'expired' : null;
};

// What of `revalidate` a feed lives by: a value is not a call, so `'call'`
// is the default interval there.
const intervalOf = (policy) => {
  if (policy.identity !== 'call') return 0;
  return policy.revalidate === 'call' ? DEFAULT_REVALIDATE : policy.revalidate;
};

// Whether a second look at a running feed settled it. Only a definite answer
// ends one — the client does not open it again after a 403 — so a function
// that threw (a 503 `undecided`), a 408, a 429 and any other 5xx leave it
// running for the next look; and so does a 4xx with a `cause`: something
// behind the function failed.
const isFinal = ({ code, cause }) => cause === undefined && code >= 400 && code < 500 && code !== 408 && code !== 429;

/**
 * What asks the functions of a right (`preAuthorize`, `authorize`), one of a
 * host: the gate has one, and what runs a procedure's rights without a gate
 * (src/adapters/fastify-bypass.js) its own.
 */
class RightsRunner {
  // When the last loud line of a stage's failure was said.
  #said = { preAuthorize: 0, authorize: 0 };

  /**
   * Every function of `stage` in turn: null once all of them allowed, else
   * the refusal — and a promise of either only where one of them answered a
   * promise: a synchronous one costs its own call and nothing else
   * (bench/auth-gate.js). Anything but `true` denies: a policy that forgot to
   * return has not allowed either. `state`: the identity that may end while a
   * function is awaited, or null for one nothing ends.
   */
  ask(client, context, policy, state, grant, stage, from = 0) {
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
        return this.#failed(client, context, stage, error);
      }
      if (isThenable(allowed)) return this.#awaited(client, context, policy, state, grant, stage, allowed, i);
      if (allowed !== true) return refusal(403, 'forbidden');
    }
    if (isLast) grant.isAuthorized = true;
    return null;
  }

  async #awaited(client, context, policy, state, grant, stage, pending, index) {
    try {
      if ((await pending) !== true) return refusal(403, 'forbidden');
    } catch (error) {
      return this.#failed(client, context, stage, error);
    }
    const over = state === null ? null : overOf(state, Date.now());
    if (over !== null) return refusal(401, over);
    return this.ask(client, context, policy, state, grant, stage, index + 1);
  }

  // Fail closed: a policy that could not decide has not allowed. Said once in
  // a while: with a database away it is every call, a stack in each line.
  #failed(client, context, stage, error) {
    const coded = codedOf(error, context);
    if (coded !== null) return coded;
    client.otel?.recordUndecided(stage);
    const now = Date.now();
    const level = now - this.#said[stage] < LOUD_INTERVAL ? 'debug' : 'warn';
    if (level === 'warn') this.#said[stage] = now;
    client.log[level]({ event: 'auth.authorize.failed', stage, err: error, method: context.method });
    return refusal(503, 'undecided', error);
  }
}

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

module.exports = {
  RETRY_BASE,
  MAX_TIMER,
  LOUD_INTERVAL,
  refusal,
  STORE_DOWN,
  unavailable,
  codedOf,
  isThenable,
  isExpired,
  createState,
  createGrant,
  watchedGrant,
  followGrant,
  rechecksOf,
  createMemory,
  overOf,
  intervalOf,
  isFinal,
  RightsRunner,
  LATE,
  within,
};
