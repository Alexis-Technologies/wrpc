'use strict';

const { hash } = require('node:crypto');

const { generateUUID } = require('../runtime/node.js');
const { createLoggerWriter } = require('../logging.js');
const { parseCookies } = require('../transport.js');
const { DISABLED: DISABLED_TELEMETRY } = require('../telemetry/shared.js');
const { backoffDelay } = require('../utils.js');
const { ConfigError, ArgumentError, WrpcError } = require('../errors.js');
const { lineLevels } = require('./errors.js');

const DEFAULT_MAX_SESSIONS = 10000;
const DEFAULT_SESSION_TTL = 24 * 60 * 60 * 1000; // 24h

// Reference implementation of the structural SessionStore contract:
// { get(token) -> data | null, set(token, data), delete(token) } — all async.
// Anything matching the shape (a Redis wrapper, a DB table) plugs in via
// the `sessions.store` option, per the zero-dependency injection rule.
//
// Sessions outlive their connection (that is what makes reconnect work),
// so this store is bounded on both axes: entries expire after `ttl` and
// the least-recently-used one is evicted past `maxSessions`. Production
// deployments should inject a real store instead.
// The options a save passes to store.set(): the row's creation, then
// updates that must find it there.
const CREATE = Object.freeze({ create: true });
const UPDATE = Object.freeze({ create: false });

// The longest a re-read of a row, or a packet credential's read, waits for
// the store. Both stand on the path of a call: a store that stopped
// answering is a failure there, not a wait without an end.
const READ_DEADLINE = 5_000;
// Failed re-reads in a row before the store is rested, and the rest's bounds.
const TRIP_AFTER = 3;
const REST_MIN = 500;
const REST_MAX = 30_000;
// How long a revocation is held against the reads that were in flight when it
// landed — far longer than a store takes — and how many are kept before the
// old ones are looked for.
const REVOCATION_AGE = 60_000;
const REVOCATIONS_KEPT = 64;

// `read` runs, and is given up on past the deadline: what it answers later
// is dropped.
const withDeadline = (read) => {
  let timer = null;
  const late = new Promise((resolve, reject) => {
    timer = setTimeout(() => {
      reject(new WrpcError('The session store did not answer in time', { code: 503 }));
    }, READ_DEADLINE);
    if (typeof timer.unref === 'function') timer.unref();
  });
  const answer = read();
  // Left behind when the deadline wins: a late failure has nobody to hear it.
  answer.catch(() => {});
  return Promise.race([answer, late]).finally(() => clearTimeout(timer));
};

const DEFAULT_COOKIE = {
  name: 'token',
  path: '/',
  httpOnly: true,
  secure: true,
  sameSite: 'Lax',
  maxAge: null, // session cookie by default
};

// RFC 6265 grammar, enforced because the token can come from an injected
// `generateToken` and the attributes from user config: a `;` or a control
// character in either would let a value smuggle extra cookie attributes (or
// a second cookie) into the Set-Cookie line.
const COOKIE_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/; // RFC 2616 token
// cookie-octet: %x21 / %x23-2B / %x2D-3A / %x3C-5B / %x5D-7E
const COOKIE_VALUE = /^[\x21\x23-\x2B\x2D-\x3A\x3C-\x5B\x5D-\x7E]*$/;
// path-value: printable ASCII minus ';' (0x3B) — spelled as positive ranges
// so no control character ever matches.
const COOKIE_PATH = /^[\x20-\x3A\x3C-\x7E]*$/;
const SAME_SITE = new Set(['Strict', 'Lax', 'None']);

// TokenTransport — where the session token lives on the wire, injected like
// a codec or a logger and checked structurally:
//   read(request) -> string | null            the token this request presents
//     request = { headers, url, declared?, meta? } — besides the raw
//     headers/url, the core passes what it already parsed: `declared` (the
//     merged declared+observed header bag, ws wrpc_h included, capped on
//     the configurable metaMaxBytes) and `meta` (the sanitized
//     connection-metadata bag, both x-wrpc-meta spellings merged,
//     kebab-keyed). Prefer them: a strategy that re-parses the wire can
//     drift from the core parser. Both are absent on the SSE channel-key
//     path, so keep a raw-header fallback for the names you read.
//   write(token) -> string | null             a Set-Cookie-style response
//                                             header value, when the carrier
//                                             can stamp one (HTTP only; a
//                                             bearer carrier returns null and
//                                             the signIn handler hands tokens
//                                             back in its result instead)
//   ambient?: boolean                         true when the BROWSER attaches
//                                             the credential without script
//                                             (a cookie) — which is exactly
//                                             what the safe-method CSRF rule
//                                             exists for; a non-ambient
//                                             carrier is exempt from it
//   clear() -> string | null                  optional; the deleting stamp
const isTokenTransport = (value) =>
  Boolean(value) && typeof value.read === 'function' && typeof value.write === 'function';

// The default: the cookie behaviour wrpc always had, expressed as one
// injectable object so a bearer or payload strategy is a peer, not a fork.
const cookieTokenTransport = (manager) => ({
  ambient: true,
  read: ({ headers }) => {
    const cookie = headers?.cookie;
    if (!cookie) return null;
    return manager.readToken(parseCookies(cookie));
  },
  write: (token) => manager.cookieHeader(token),
  clear: () => manager.cookieDeleteHeader(),
});

const createProxy = (data, save) =>
  new Proxy(data, {
    set: (target, key, value) => {
      // defineProperty rather than assignment: session state can carry keys
      // that came off the wire, and a plain `state['__proto__'] = x` would
      // swap the state object's prototype instead of storing a value — the
      // same rule router.js applies to unit and method names (assignKey).
      Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
      if (save) save(target);
      return true;
    },
    // Removing a key is a write as much as setting one, and it had no trap:
    // `delete session.state.cart` changed the object in memory and never
    // reached the store, so the next connection of the session — or this
    // one after a reconnect — had the key back. Saved only when there was
    // something to remove.
    deleteProperty: (target, key) => {
      if (!Object.hasOwn(target, key)) return true;
      const removed = Reflect.deleteProperty(target, key);
      if (removed && save) save(target);
      return removed;
    },
  });

const buildCookie = (name, value, options) => {
  if (!COOKIE_NAME.test(name)) {
    throw new ArgumentError(`buildCookie: invalid cookie name`);
  }
  if (typeof value !== 'string' || !COOKIE_VALUE.test(value)) {
    throw new ArgumentError('buildCookie: the value contains characters RFC 6265 forbids in a cookie');
  }
  if (typeof options.path !== 'string' || !COOKIE_PATH.test(options.path)) {
    throw new ArgumentError('buildCookie: invalid Path attribute');
  }
  const parts = [`${name}=${value}`, `Path=${options.path}`];
  if (options.maxAge !== null && options.maxAge !== undefined) {
    if (!Number.isSafeInteger(options.maxAge)) throw new ArgumentError('buildCookie: maxAge must be an integer');
    parts.push(`Max-Age=${options.maxAge}`);
  }
  if (options.httpOnly) parts.push('HttpOnly');
  if (options.secure) parts.push('Secure');
  if (options.sameSite) {
    if (!SAME_SITE.has(options.sameSite)) {
      throw new ArgumentError(`buildCookie: sameSite must be one of ${[...SAME_SITE].join(', ')}`);
    }
    parts.push(`SameSite=${options.sameSite}`);
  }
  return parts.join('; ');
};

// What a session shares with the saver that writes its state and with the
// manager that reads its row again.
const createLifecycle = (data, readAt = Date.now()) => ({
  // The object behind the `state` proxy: what a fresher row is put into.
  data,
  ended: false,
  // Why it ended: 'revoked' (a logout, a revocation) or 'expired' (its row
  // is gone, or a renewed token took its place); null while it lives.
  reason: null,
  // Told once when it ends: the connection that holds it (Client).
  onEnd: null,
  // When the store was asked for the row this state came from — before the
  // answer, so a row deleted meanwhile is never counted as seen later.
  readAt,
  // Writes of the state so far, and the last one still on its way: a row
  // read beside a write says nothing about it.
  writes: 0,
  saving: null,
});

let lifecycleOf = null;

class Session {
  #lifecycle;
  // Its token's hash, once a revocation asked (tokenHashOf).
  tokenHash = null;

  static {
    lifecycleOf = (session) => session.#lifecycle;
  }

  constructor(token, data, save, lifecycle = createLifecycle(data)) {
    this.token = token;
    this.#lifecycle = lifecycle;
    this.state = createProxy(data, save);
  }

  /** True once the session was finalized: no save of its state lands after this. */
  get ended() {
    return this.#lifecycle.ended;
  }

  /** Why it ended: 'revoked' or 'expired'; null while it lives. */
  get endReason() {
    return this.#lifecycle.reason;
  }

  /** When the store last vouched for it (epoch ms). */
  get readAt() {
    return this.#lifecycle.readAt;
  }

  // Called by finalizeSession before the store delete: a save still queued
  // for this session (the microtask below) must not resurrect it. A session
  // that expired and is then revoked is revoked: the stronger word stays.
  end(reason = 'revoked') {
    endSession(this.#lifecycle, reason);
  }

  /** The one listener of its end — the connection that holds it. */
  onEnd(listener) {
    this.#lifecycle.onEnd = listener;
  }
}

const endSession = (lifecycle, reason) => {
  if (lifecycle.ended) {
    if (reason === 'revoked') lifecycle.reason = reason;
    return;
  }
  lifecycle.ended = true;
  lifecycle.reason = reason;
  lifecycle.onEnd?.(reason);
};

// A fresher row, put into the state object the session already has: a
// handler that holds `session.state` across an await holds this very
// object, and one it kept from before the read would write its stale row
// over the fresh one. Keys are removed one by one and never all at once: a
// store in this process may answer with the same object.
const adoptRow = (target, row) => {
  if (target === row) return;
  const gone = Object.keys(target);
  for (let i = 0; i < gone.length; i++) {
    if (!Object.hasOwn(row, gone[i])) delete target[gone[i]];
  }
  const keys = Object.keys(row);
  for (let i = 0; i < keys.length; i++) {
    const value = row[keys[i]];
    Object.defineProperty(target, keys[i], { value, enumerable: true, writable: true, configurable: true });
  }
};

// The subject a session belongs to: the `id` of its state — the principal
// `RpcServer#revoke({ subject })` names. Undefined where there is none.
const subjectOf = (state) => (typeof state?.id === 'string' && state.id.length > 0 ? state.id : undefined);

// What a backplane and a log line may carry of a token: its SHA-256, never
// the token — neither is where a credential travels.
const hashToken = (token) => hash('sha256', token, 'base64url');

// The hash of the token `holder` holds — a session, what the per-call gate
// knows of a packet credential — kept in its `tokenHash` slot: a revocation
// compares it on every connection of the instance, and must not hash every
// token every time (bench/revocation.js). A host's pseudo-session has no slot.
const tokenHashOf = (holder, token) => {
  if (typeof token !== 'string') return null;
  if (holder.tokenHash === undefined) return hashToken(token);
  return (holder.tokenHash ??= hashToken(token));
};

// Whether a revocation — a token's hash, or a subject with the one token
// hash to spare — names a session. `hashOf` is asked only when needed.
const isRevoked = ({ token, subject, except }, hashOf, id) => {
  if (token !== undefined) return hashOf() === token;
  return id === subject && (except === undefined || hashOf() !== except);
};

class MemorySessionStore {
  #sessions = new Map(); // token -> { data, expires }
  #maxSessions = 0;
  #ttl = 0;
  #log;
  #otel;

  constructor({
    maxSessions = DEFAULT_MAX_SESSIONS,
    ttl = DEFAULT_SESSION_TTL,
    now = Date.now,
    logger = false,
    otel = null,
  } = {}) {
    this.#maxSessions = maxSessions;
    this.#ttl = ttl;
    this.now = now;
    this.#log = createLoggerWriter(logger);
    this.#otel = otel ?? DISABLED_TELEMETRY;
  }

  get size() {
    return this.#sessions.size;
  }

  #expired(entry) {
    return this.#ttl > 0 && entry.expires <= this.now();
  }

  async get(token) {
    const entry = this.#sessions.get(token);
    if (!entry) return null;
    if (this.#expired(entry)) {
      this.#sessions.delete(token);
      return null;
    }
    // Map keeps insertion order: re-insert to mark as recently used
    this.#sessions.delete(token);
    this.#sessions.set(token, entry);
    return entry.data;
  }

  // `create: false` (every write after the first): a row that is gone —
  // deleted, or expired — is not brought back; false says so.
  async set(token, data, { create = true, subject } = {}) {
    if (!create) {
      const entry = this.#sessions.get(token);
      if (!entry || this.#expired(entry)) {
        if (entry) this.#sessions.delete(token);
        return false;
      }
    }
    this.#sessions.delete(token);
    this.#sessions.set(token, { data, expires: this.now() + this.#ttl, subject });
    this.#evict();
    return true;
  }

  async delete(token) {
    this.#sessions.delete(token);
  }

  /** Every row of a subject but the one of `exceptToken`; answers how many went. */
  async deleteBySubject(subject, exceptToken) {
    let rows = 0;
    for (const session of this.#sessions) {
      if (session[1].subject !== subject || session[0] === exceptToken) continue;
      this.#sessions.delete(session[0]);
      rows++;
    }
    return rows;
  }

  /** Sliding expiry: a session in active use should not expire mid-use. */
  async touch(token) {
    const entry = this.#sessions.get(token);
    if (!entry || this.#expired(entry)) return;
    entry.expires = this.now() + this.#ttl;
  }

  #evict() {
    if (this.#ttl > 0) {
      for (const session of this.#sessions) {
        if (!this.#expired(session[1])) break; // oldest first: stop at the first live one
        this.#sessions.delete(session[0]);
        this.#otel.recordSession('expire', 'ok');
      }
    }
    // Capacity eviction, unlike the TTL sweep above, throws away sessions
    // that are still LIVE — someone signed in is signed out, with no error
    // anywhere and no way to tell it from an ordinary expiry. One line per
    // sweep carrying a count, never one per session: a store pinned at its
    // ceiling evicts on every create, and a line each would be the flood.
    let evicted = 0;
    while (this.#maxSessions > 0 && this.#sessions.size > this.#maxSessions) {
      const oldest = this.#sessions.keys().next().value;
      this.#sessions.delete(oldest);
      this.#otel.recordSession('evict', 'ok');
      evicted++;
    }
    if (evicted > 0) {
      this.#log.warn({ event: 'session.evict', evicted, max: this.#maxSessions });
    }
  }
}

// Per-server session facility (replaces the old module-global Map shared
// by every Server in the process).
class SessionManager {
  #log;
  #otel;
  // Whether the store deletes by subject (`deleteBySubject`, optional).
  #bySubject = false;
  // The revocations a store read in flight must be held against, oldest
  // first and numbered: a read minds those that landed after it began.
  #revocations = [];
  #revocation = 0;
  // The revocations whose rows are still being deleted, by what they name:
  // nothing they name is restored meanwhile, whenever its read began.
  #open = new Map();
  // The store's health as its re-reads find it: failures in a row, until
  // when it rests, and how many rests there were (#rest).
  #failures = 0;
  #restUntil = 0;
  #rests = 0;
  #levels = lineLevels();

  constructor(options = {}, logger = globalThis.console, otel = null) {
    const { store = null, generateToken = generateUUID, cookie = {}, transport } = options;
    this.#log = createLoggerWriter(logger);
    this.#otel = otel ?? DISABLED_TELEMETRY;
    // The default store is built HERE so it inherits this writer: a store
    // the application constructed is its own to configure, but the one wrpc
    // makes on its behalf should report where everything else does.
    this.store = store ?? new MemorySessionStore({ logger: this.#log, otel: this.#otel });
    this.#bySubject = typeof this.store.deleteBySubject === 'function';
    this.generateToken = generateToken;
    this.cookie = { ...DEFAULT_COOKIE, ...cookie };
    // The injected token carrier; the cookie default keeps the behaviour
    // wrpc always had, byte for byte.
    if (transport !== undefined && !isTokenTransport(transport)) {
      throw new ConfigError('SessionManager: sessions.transport must provide read(request) and write(token)');
    }
    this.transport = transport ?? cookieTokenTransport(this);
  }

  // One store write per turn, not one per assignment: a handler that sets
  // three fields on `session.state` used to cost three round trips to a
  // shared store. The first write schedules the save on a microtask, the
  // rest of the turn rides along, and a session ended meanwhile is not
  // written back — that would resurrect what finalizeSession just deleted.
  //
  // Every write but the one that creates the row is CONDITIONAL —
  // `set(token, state, { create: false })` — and a store answering `false`
  // to it is saying the row is gone: a logout on another connection or
  // instance landed first, and this write must not undo it (an
  // unconditional SET used to resurrect the session, token and all). The
  // session ends here then. A store may ignore the option and answer as
  // before; only the three built-in ones refuse.
  #saver(token, lifecycle, create) {
    let pending = false;
    let first = create;
    const flush = (state) => {
      pending = false;
      if (lifecycle.ended) return;
      const options = this.#writeOptions(first, state);
      first = false;
      // A store whose set() throws instead of rejecting would otherwise
      // throw out of a microtask — the process, not the session.
      let saved = null;
      try {
        saved = Promise.resolve(this.store.set(token, state, options));
      } catch (error) {
        saved = Promise.reject(error);
      }
      const saving = saved.then(
        (result) => {
          if (lifecycle.saving === saving) lifecycle.saving = null;
          if (result !== false || lifecycle.ended) return;
          this.#log.warn({ event: 'session.save', reason: 'gone' });
          // No row to write to: it expired, or a logout that nobody told
          // this instance of deleted it. A renewed credential may help.
          endSession(lifecycle, 'expired');
        },
        (error) => {
          if (lifecycle.saving === saving) lifecycle.saving = null;
          this.#log.error({ err: error, event: 'session.save' });
        },
      );
      lifecycle.saving = saving;
    };
    return (state, now = false) => {
      lifecycle.writes++;
      if (now) return void flush(state);
      if (pending) return;
      pending = true;
      queueMicrotask(() => flush(state));
    };
  }

  // A store that can delete by subject is told whose row it writes; any
  // other is handed the two frozen bags it always was.
  #writeOptions(create, state) {
    const subject = this.#bySubject ? subjectOf(state) : undefined;
    if (subject === undefined) return create ? CREATE : UPDATE;
    return { create, subject };
  }

  create(token = this.generateToken(), data = {}) {
    const lifecycle = createLifecycle(data);
    const save = this.#saver(token, lifecycle, true);
    save(data, true); // persist the initial state NOW so restore works immediately
    this.#otel.recordSession('create', 'ok');
    return new Session(token, data, save, lifecycle);
  }

  async restore(token) {
    const readAt = Date.now();
    const data = await this.#read(token);
    if (!data) return null;
    this.#touch(token, data);
    const lifecycle = createLifecycle(data, readAt);
    return new Session(token, data, this.#saver(token, lifecycle, false), lifecycle);
  }

  // Sliding expiry, when the store supports it: restoring IS active use,
  // and a shared-store session must not expire under a connected client.
  // Optional and fire-and-forget — a store without touch() keeps absolute
  // TTLs, which is a valid policy too.
  #touch(token, data) {
    if (typeof this.store.touch !== 'function') return;
    const subject = this.#bySubject ? subjectOf(data) : undefined;
    const touched = subject === undefined ? this.store.touch(token) : this.store.touch(token, { subject });
    Promise.resolve(touched).then(
      () => this.#otel.recordSession('touch', 'ok'),
      (error) => {
        this.#otel.recordSession('touch', 'error');
        this.#log.error({ err: error, event: 'session.touch' });
      },
    );
  }

  // One row, unless a revocation that names it landed while the store was
  // asked: an answer given before the delete must not bring the session back.
  async #read(token) {
    const since = this.#revocation;
    const data = await this.store.get(token);
    if (!data) return null;
    const hashOf = () => hashToken(token);
    for (const entry of this.#open) {
      const { spec, until } = entry[1];
      if (until <= Date.now()) this.#open.delete(entry[0]);
      else if (isRevoked(spec, hashOf, subjectOf(data))) return null;
    }
    const landed = this.#revocations;
    for (let i = landed.length - 1; i >= 0 && landed[i].number > since; i--) {
      if (isRevoked(landed[i].spec, hashOf, subjectOf(data))) return null;
    }
    return data;
  }

  /**
   * A revocation (hashes, as a backplane carries them): no read gives back
   * what it names — not one in flight, nor one that begins before its rows
   * are gone, which is what `done` says. A `done` that never comes — the
   * instance that deletes them died — is taken as said after a while.
   */
  revoked(spec, done = false) {
    const now = Date.now();
    const key = `${spec.token ?? ''} ${spec.subject ?? ''} ${spec.except ?? ''}`;
    if (done) this.#open.delete(key);
    else this.#open.set(key, { spec, until: now + READ_DEADLINE });
    this.#revocations.push({ number: ++this.#revocation, at: now, spec });
    if (this.#revocations.length < REVOCATIONS_KEPT || this.#revocations[0].at > now - REVOCATION_AGE) return;
    let fresh = 0;
    while (this.#revocations[fresh].at <= now - REVOCATION_AGE) fresh++;
    this.#revocations = this.#revocations.slice(fresh);
  }

  /**
   * Asks the store again for a live session: true while its row is there —
   * the fresher state is then in the session's own `state` object — and
   * false once it is gone, which ends the session as `expired`. Rejects when
   * the store failed, answered nothing for READ_DEADLINE, or is being rested
   * after a run of failures (`retryAt`).
   */
  async revalidate(session) {
    const lifecycle = lifecycleOf(session);
    if (lifecycle.ended) return false;
    const probing = this.#rest();
    const readAt = Date.now();
    let writes = 0;
    let row = null;
    try {
      row = await withDeadline(async () => {
        // A write on its way is waited for — the one this very turn queued
        // included, it is flushed by a microtask — and the row read after
        // it: one read beside it would put the old state back, for good.
        await Promise.resolve();
        if (lifecycle.saving !== null) await lifecycle.saving;
        // Another began meanwhile: this read says whether the row is there,
        // and nothing about the state.
        writes = lifecycle.saving === null ? lifecycle.writes : -1;
        return await this.#read(session.token);
      });
    } catch (error) {
      this.#failed(error, probing);
      throw error;
    }
    this.#recovered();
    // Ended while the store was asked: its row says nothing any more.
    if (lifecycle.ended) return false;
    if (row === null) {
      this.#otel.recordSession('revalidate', 'miss');
      endSession(lifecycle, 'expired');
      return false;
    }
    this.#otel.recordSession('revalidate', 'hit');
    lifecycle.readAt = readAt;
    // Written since: the state in hand is the newer one, and its save is
    // what the store will hold.
    if (lifecycle.writes === writes) adoptRow(lifecycle.data, row);
    this.#touch(session.token, row);
    return true;
  }

  /** A packet credential's session: `restore`, held to the read deadline. */
  lookup(token) {
    return withDeadline(() => this.restore(token));
  }

  /** Until when re-reads are not asked of a store that keeps failing (epoch ms); 0 when they are. */
  get retryAt() {
    return this.#failures >= TRIP_AFTER ? this.#restUntil : 0;
  }

  // Past TRIP_AFTER failures in a row the store rests for every connection
  // at once, and then ONE read goes through: a store that is down is not
  // asked by a thousand sockets, each on a schedule of its own. Counted over
  // re-reads only — rows the store has answered before — so a token made to
  // fail its read cannot rest the store for everyone.
  #rest() {
    if (this.#failures < TRIP_AFTER) return false;
    const now = Date.now();
    if (now < this.#restUntil) throw new WrpcError('The session store is being rested', { code: 503 });
    // Whoever comes while this one is asking waits for its answer.
    this.#restUntil = now + READ_DEADLINE;
    return true;
  }

  #failed(error, probing) {
    this.#otel.recordSession('revalidate', 'error');
    this.#failures++;
    const failures = this.#failures;
    let retryIn = 0;
    if (failures >= TRIP_AFTER && (probing || failures === TRIP_AFTER)) {
      const attempt = probing ? this.#rests : 0;
      retryIn = Math.max(REST_MIN, backoffDelay({ attempt, minDelay: 2 * REST_MIN, maxDelay: REST_MAX }));
      this.#rests = attempt + 1;
      this.#restUntil = Date.now() + retryIn;
    }
    this.#log[this.#levels('session.revalidate')]({ event: 'session.revalidate', err: error, failures, retryIn });
  }

  #recovered() {
    if (this.#failures >= TRIP_AFTER) this.#log.info({ event: 'session.store.recovered', failures: this.#failures });
    this.#failures = 0;
    this.#rests = 0;
    this.#restUntil = 0;
  }

  /**
   * Deletes every row of a subject but the one of `except`: how many, or
   * null when the store cannot (no `deleteBySubject`) or failed — said as a
   * warning, because the rows left let their holders in again.
   */
  async destroySubject(subject, except) {
    if (!this.#bySubject) {
      this.#log.warn({ event: 'session.revoke.rows', reason: 'unsupported' });
      return null;
    }
    try {
      const rows = await this.store.deleteBySubject(subject, except);
      this.#otel.recordSession('destroy', 'ok');
      return typeof rows === 'number' ? rows : null;
    } catch (error) {
      this.#otel.recordSession('destroy', 'error');
      this.#log.error({ err: error, event: 'session.revoke.rows', reason: 'failed' });
      return null;
    }
  }

  async destroy(token, state = null) {
    // Guarded, and not only for tidiness: `initializeSession` calls
    // finalizeSession() through `void`, so a store.delete that rejects had
    // nowhere to land and took the process down with an unhandled rejection
    // — a Redis blip ending the server rather than one session. Logged
    // instead: the in-memory half of the session is already gone, and a
    // stored row that outlives it expires on its own TTL.
    try {
      const subject = this.#bySubject ? subjectOf(state) : undefined;
      if (subject !== undefined) await this.store.delete(token, { subject });
      else await this.store.delete(token);
      this.#otel.recordSession('destroy', 'ok');
      return true;
    } catch (error) {
      this.#otel.recordSession('destroy', 'error');
      this.#log.error({ err: error, event: 'session.destroy' });
      return false;
    }
  }

  cookieHeader(token) {
    return buildCookie(this.cookie.name, token, this.cookie);
  }

  cookieDeleteHeader() {
    return buildCookie(this.cookie.name, 'deleted', { ...this.cookie, maxAge: 0 });
  }

  readToken(cookies) {
    return cookies[this.cookie.name] ?? null;
  }
}

module.exports = {
  READ_DEADLINE,
  isTokenTransport,
  createProxy,
  buildCookie,
  Session,
  subjectOf,
  hashToken,
  tokenHashOf,
  isRevoked,
  MemorySessionStore,
  SessionManager,
};
