'use strict';

// What keeps a client's credential good while its connection lives: the
// per-packet credential itself, the refresh that renews it (one run for every
// refusal, a schedule, a breaker that rests it), the feeds a refresh still
// owes, and the sign-out that a refused credential ends in. WrpcClient owns
// the connection, the calls and the feeds; this owns whether they may go on.

const { ConfigError, WrpcError } = require('../errors.js');
const { backoffDelay } = require('../utils.js');

// What a refusal's `details.reason` says (a 4.0 server's per-call gate): a
// right the caller lacks is never helped by a new credential, and a revoked
// session is over — neither is refreshed.
const reasonOf = (error) => error?.details?.reason;
const isForbidden = (error) => error?.code === 403 && reasonOf(error) === 'forbidden';
const isRevoked = (error) => error?.code === 401 && reasonOf(error) === 'revoked';

// The refusal a caller gets back while its credential is being renewed and
// its own deadline came first: the original, saying the refresh goes on.
const pendingRefusal = (error) =>
  new WrpcError(error.message, { code: error.code, details: { ...error.details, refresh: 'pending' } });

const cancelled = () => new WrpcError('Cancelled by the caller', { code: 499 });

// The refresh schedule's defaults: five attempts a growing wait apart, then
// a minute when a refusal does not start one.
const REFRESH_RETRY = Object.freeze({ attempts: 5, minDelay: 500, maxDelay: 30_000 });
const REFRESH_COOLDOWN = 60_000;
const SIGN_OUT_MODES = new Set(['anonymous', 'close']);
const EXHAUSTED_MODES = new Set(['wait', 'signOut']);

// What a run's race answers when the connection went under it.
const CUT = Symbol('cut');

// A wait that an abort ends early — resolved either way, the caller looks at
// its signal when it wakes: a cancelled call used to sleep out its backoff
// first. Not unref'd: a call is awaited across it, and on a request transport
// between retries no socket holds the process open.
const pause = (ms, signal) => {
  let wake = null;
  const woken = new Promise((resolve) => {
    wake = resolve;
  });
  const timer = setTimeout(wake, ms);
  signal?.addEventListener('abort', wake, { once: true });
  return woken.then(() => {
    clearTimeout(timer);
    signal?.removeEventListener('abort', wake);
  });
};

/**
 * `host` is the client's side of it: `client` (what the application's hooks
 * are handed), `active()`, `authenticating()`, `within(promise)` (the bound
 * of every hook), `reopen(record)`, `fail(record, error)`, `isLive(record)`,
 * `escalate(error, source)`, and the plain `log`, `otel`, `random`,
 * `callTimeout`.
 */
class Renewal {
  #host;
  #handler = null;
  #codes = [401];
  // How a refresh that failed is told apart (the credential was refused, the
  // user is signed out; anything else is the server's moment and is tried
  // again), its schedule, and the breaker that rests it.
  #fatal = [401, 403];
  #retry = REFRESH_RETRY;
  #cooldown = REFRESH_COOLDOWN;
  #onExhausted = 'wait';
  #breakerUntil = 0;
  // The run in progress, and what tells it that the connection went.
  #running = null;
  #line = null;
  // The feeds a refresh still owes, and the timer that tries again for them:
  // a client that only listens has no call whose refusal would.
  #owed = new Set();
  #timer = null;
  // Signed out: nothing is refreshed until a sign-in. `#leaving` is the
  // application's hook at work.
  #mode = 'anonymous';
  #onSignOut = null;
  #signedOut = false;
  #leaving = null;
  // The per-packet credential: the function, and what it last answered.
  #source = null;
  #credential = null;
  // Which credential this is: counted up whenever it is renewed, so a
  // refusal that was on its way meanwhile is known to be of the one before.
  #generation = 0;

  constructor(options, host) {
    this.#host = host;
    const { refresh, credential, signOut = 'anonymous', onSignOut = null } = options;
    if (typeof refresh === 'function') this.#handler = refresh;
    else if (refresh !== undefined && refresh !== null) this.#schedule(refresh);
    if (!SIGN_OUT_MODES.has(signOut)) {
      throw new ConfigError("WrpcClient: options.signOut must be 'anonymous' or 'close'");
    }
    if (onSignOut !== null && typeof onSignOut !== 'function') {
      throw new ConfigError('WrpcClient: options.onSignOut must be a function');
    }
    if (credential !== undefined && credential !== null && typeof credential !== 'function') {
      throw new ConfigError('WrpcClient: options.credential must be a function');
    }
    this.#mode = signOut;
    this.#onSignOut = onSignOut;
    this.#source = credential ?? null;
  }

  #schedule({ handler, on, fatal, retry, cooldown, onExhausted }) {
    if (typeof handler !== 'function') {
      throw new ConfigError('WrpcClient: options.refresh must be a function or { on?, handler }');
    }
    this.#handler = handler;
    if (Array.isArray(on) && on.length > 0) this.#codes = [...on];
    if (fatal !== undefined) {
      if (!Array.isArray(fatal)) throw new ConfigError('WrpcClient: options.refresh.fatal must be an array of codes');
      this.#fatal = [...fatal];
    }
    if (retry === false) this.#retry = { ...REFRESH_RETRY, attempts: 1 };
    else if (retry !== undefined) {
      const attempts = retry?.attempts ?? REFRESH_RETRY.attempts;
      if (!(Number.isInteger(attempts) && attempts > 0)) {
        throw new ConfigError('WrpcClient: options.refresh.retry.attempts must be a positive integer');
      }
      this.#retry = { ...REFRESH_RETRY, ...retry, attempts };
    }
    if (cooldown !== undefined) {
      if (!(Number.isInteger(cooldown) && cooldown >= 0 && cooldown < 2 ** 31)) {
        throw new ConfigError('WrpcClient: options.refresh.cooldown must be milliseconds (0: no breaker)');
      }
      this.#cooldown = cooldown;
    }
    if (onExhausted !== undefined) {
      if (!EXHAUSTED_MODES.has(onExhausted)) {
        throw new ConfigError("WrpcClient: options.refresh.onExhausted must be 'wait' or 'signOut'");
      }
      this.#onExhausted = onExhausted;
    }
  }

  /** Whether refusals are renewed at all. */
  get refreshes() {
    return this.#handler !== null;
  }

  /** Whether packets carry a credential of their own. */
  get carries() {
    return this.#source !== null;
  }

  /** What every call, subscribe and event packet carries in `auth`; null for no field. */
  get credential() {
    return this.#credential;
  }

  get generation() {
    return this.#generation;
  }

  get signedOut() {
    return this.#signedOut;
  }

  /** Read on every open, after `authenticate`, and inside every refresh run: a packet takes it without waiting. */
  async readCredential() {
    if (this.#source === null) return;
    const value = await this.#host.within(this.#source(this.#host.client));
    this.#credential = typeof value === 'string' && value.length > 0 ? value : null;
  }

  // Refusals

  #isListed(error) {
    return this.#codes.includes(error?.code) && !isForbidden(error);
  }

  /**
   * A call's refusal as it arrives, whoever waits for it: a revoked session
   * is over whatever the caller does — unless the refusal is of a credential
   * renewed since, which says nothing of the one in hand.
   */
  refused(error, generation) {
    if (isRevoked(error) && generation === this.#generation) this.signOut('revoked', error);
  }

  /**
   * One call with its renewal: `issue` runs once, and once more behind a
   * refusal that a refresh answered for. A second refusal surfaces as it is:
   * no loop by construction. Never fires inside the authenticate hook — the
   * hook heals connections, and a refresh its own calls triggered would
   * recurse. The caller waits no longer than its own `deadline`, and not at
   * all once its `signal` aborts; the run goes on without it.
   */
  guard(issue, { deadline = 0, signal = null } = {}, late = false) {
    // Captured at issue time: a call made BY the refresh handler is issued
    // while a run is in progress, and joining that same run would await the
    // very promise that is awaiting this call — a permanent, client-wide
    // deadlock, since every later refused call joins the parked run too. A
    // call refused under the run it was issued in surfaces its refusal; a
    // call issued before the run joins it, which is what keeps ten
    // concurrent 401s at one refresh.
    const joined = this.#running;
    const generation = this.#generation;
    return issue().catch(async (error) => {
      // A hook of this client's said it, not the server.
      if (this.#host.isOwn(error)) throw error;
      const revoked = isRevoked(error);
      if (!revoked && !this.#isListed(error)) throw error;
      if (this.#running !== null && this.#running === joined) throw error;
      // Refused for the credential before: the new one is asked with, and a
      // refresh that just ended is not run again for it.
      if (generation !== this.#generation && !late && this.#host.active()) {
        return this.guard(issue, { deadline, signal }, true);
      }
      if (revoked) this.refused(error, generation);
      if (revoked || !this.#host.active() || this.#host.authenticating() || this.#signedOut) throw error;
      // The breaker rests the refresh after a run of failures: the refusal
      // comes back at once, saying a renewal is pending.
      if (this.#breakerUntil > Date.now()) throw pendingRefusal(error);
      const outcome = await this.#await(error, deadline, signal);
      if (outcome === 'ok') return issue();
      if (outcome === 'cancelled') throw cancelled();
      // The caller gets the refusal it actually received; the refresh's own
      // failure is the hook's business, said once per run (refresh.failed).
      throw outcome === 'pending' ? pendingRefusal(error) : error;
    });
  }

  // How long a caller waits for a run: 'ok', 'pending' (still running at its
  // deadline, or failed for now), 'cancelled', or 'fatal' (signed out).
  #await(error, deadline, signal) {
    const settled = this.#run(error).then((outcome) => (outcome === 'transient' ? 'pending' : outcome));
    let timer = null;
    let stop = null;
    const left = new Promise((resolve) => {
      if (deadline > 0) timer = setTimeout(resolve, deadline, 'pending');
      if (!signal) return;
      stop = () => resolve('cancelled');
      if (signal.aborted) stop();
      else signal.addEventListener('abort', stop, { once: true });
    });
    return Promise.race([left, settled]).finally(() => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', stop);
    });
  }

  /**
   * A feed's refusal — its `end` with an error: true when the feed is renewed
   * and its record kept, false when the refusal is the feed's end. After an
   * outage longer than the credential, the reconnect's re-subscribe earns a
   * terminal refusal while plain calls heal through refresh — a
   * healthy-looking client whose feeds are silently dead.
   */
  feedRefused(record, error) {
    const revoked = isRevoked(error);
    if (!revoked && !this.#isListed(error)) return false;
    // Refused for the credential before.
    if (record.generation !== this.#generation && !this.#signedOut) {
      this.#host.reopen(record);
      return true;
    }
    if (revoked) this.signOut('revoked', error);
    if (revoked || this.#handler === null || this.#signedOut) return false;
    // Opened again a moment ago and refused again: a new credential does not
    // help this one. A feed that has been open for longer — a quiet one shows
    // no value that would say so — earned another.
    if (record.renewedAt > 0 && Date.now() - record.renewedAt < this.#host.callTimeout) return false;
    if (this.#breakerUntil > Date.now()) {
      this.#owe(record, error);
      return true;
    }
    void this.#run(error).then((outcome) => {
      if (!this.#host.isLive(record)) return;
      if (outcome === 'ok') return void this.#reopen(record);
      if (outcome === 'transient') return void this.#owe(record, error);
      // Signed out: deliver the refusal the feed earned. Logged like its
      // call-side twin (`refresh.failed`): a feed dying for want of a
      // credential looks, from the application, exactly like a feed with
      // nothing to say.
      this.#host.log.warn({ event: 'subscription.refresh', id: record.id });
      this.#host.fail(record, error);
    });
    return true;
  }

  #reopen(record) {
    record.renewedAt = Date.now();
    if (this.#host.active()) this.#host.reopen(record);
  }

  // Feeds owed a refresh: opened again once one succeeds, and tried for when
  // the breaker's rest is over — nothing else would on a client that only
  // listens.
  #owe(record, error) {
    record.refusal = error;
    this.#owed.add(record);
    this.#watchOwed();
  }

  #watchOwed() {
    if (this.#timer !== null || this.#owed.size === 0 || this.#signedOut || !this.#host.active()) return;
    const rest = this.#breakerUntil - Date.now();
    this.#timer = setTimeout(
      () => {
        this.#timer = null;
        this.#retryOwed();
      },
      rest > 0 ? rest : this.#retry.maxDelay,
    );
    if (typeof this.#timer.unref === 'function') this.#timer.unref();
  }

  #retryOwed() {
    let cause = null;
    for (const record of this.#owed) {
      if (this.#host.isLive(record)) cause ??= record.refusal;
      else this.#owed.delete(record);
    }
    if (cause === null || this.#signedOut || !this.#host.active()) return;
    void this.#run(cause).then(() => this.#watchOwed());
  }

  #reopenOwed() {
    const owed = Array.from(this.#owed);
    this.#owed.clear();
    for (let i = 0; i < owed.length; i++) if (this.#host.isLive(owed[i])) this.#reopen(owed[i]);
  }

  // The refresh

  // Ten concurrent refusals produce ONE run; everyone awaits it. The first
  // refusal's error is the one the handler sees. The handler is invoked one
  // microtask LATER, never synchronously: guard()'s joined-run capture reads
  // `#running` at issue time, and a handler whose synchronous prefix issues a
  // call must find the run already assigned — or that call would join the
  // run that is awaiting it. Settles 'ok', 'transient' or 'fatal'; never
  // rejects.
  #run(error) {
    if (this.#running !== null) return this.#running;
    this.#running = Promise.resolve()
      .then(() => this.#attempts(error))
      .finally(() => {
        this.#running = null;
      });
    return this.#running;
  }

  // One run: attempts a growing wait apart while the connection is up — with
  // none, a refresh would go nowhere, and the reconnect's `authenticate`
  // heals instead; the run ends with the connection it began on, whatever it
  // was waiting for. A breaker whose rest is over lets ONE attempt through.
  async #attempts(cause) {
    const line = new AbortController();
    const { signal } = line;
    this.#line = line;
    const cut = new Promise((resolve) => signal.addEventListener('abort', () => resolve(CUT), { once: true }));
    const attempts = this.#breakerUntil > 0 ? 1 : this.#retry.attempts;
    const isUp = () => !signal.aborted && this.#host.active();
    let failure = null;
    for (let attempt = 0; attempt < attempts && isUp(); attempt++) {
      if (attempt > 0) {
        await pause(backoffDelay({ ...this.#retry, attempt: attempt - 1, random: this.#host.random }), signal);
      }
      if (!isUp()) break;
      try {
        if ((await Promise.race([this.#renew(cause), cut])) === CUT) break;
        this.#host.otel.recordRefresh('ok');
        this.#breakerUntil = 0;
        this.#generation++;
        this.#reopenOwed();
        return 'ok';
      } catch (error) {
        failure = error;
        if (this.isFatal(error)) break;
      }
    }
    const fatal = failure !== null && this.isFatal(failure);
    if (failure !== null) this.#failed(failure, cause, !fatal);
    if (fatal) {
      this.signOut('refresh', failure);
      return 'fatal';
    }
    // Disconnected: nothing was tried, or the try was cut short — the
    // reconnect heals it, and the breaker stays as it was.
    if (!isUp()) return 'transient';
    if (this.#cooldown > 0) {
      this.#breakerUntil = Date.now() + this.#cooldown;
      this.#say('refresh-stalled', 'listener.refresh-stalled', { error: failure, cooldown: this.#cooldown });
    }
    if (this.#onExhausted === 'signOut') {
      this.signOut('refresh-unavailable', failure);
      return 'fatal';
    }
    return 'transient';
  }

  // The credential is read again inside the run: every call it re-issues
  // carries the one the refresh produced.
  async #renew(cause) {
    await this.#host.within(this.#handler(this.#host.client, cause));
    await this.#host.redeclare();
    await this.readCredential();
  }

  /**
   * Only a refused credential signs a user out: the refresh call — or the
   * `authenticate` of a reconnect — answered a code of `refresh.fatal` (401,
   * 403), or the hook said so itself. A server restarting (503, a closed
   * socket, 408) is not a reason.
   */
  isFatal(error) {
    return error?.signOut === true || this.#fatal.includes(error?.code);
  }

  // Observable ONCE per run, not per joined caller — symmetric with the
  // authenticate hook, which logs and emits on failure. A refresh dying
  // silently left credential rot invisible: callers surface their original
  // refusal, so nothing else says why.
  #failed(error, cause, transient) {
    this.#host.otel.recordRefresh('failed');
    this.#host.log.warn({ event: 'refresh.failed', err: error, transient });
    this.#say('refresh-failed', 'listener.refresh-failed', { error, cause, transient });
  }

  // An event of the client's; `source` is what a listener of it that throws
  // is logged as.
  #say(name, source, payload) {
    const { client, escalate } = this.#host;
    void client.emit(name, payload).catch((error) => escalate(error, source));
  }

  // Signing out and in

  /**
   * Signed out, once: the feeds a refresh owed will not get one, then the
   * application hears it — its `onSignOut`, where a token store is cleared,
   * and behind it 'signed-out', whose listener may sign in again at once —
   * and under `signOut: 'close'` the client closes; 'anonymous' keeps it for
   * public methods.
   */
  signOut(reason, error) {
    if (this.#signedOut) return;
    this.#signedOut = true;
    this.#host.log.info({ event: 'signed-out', reason });
    const owed = Array.from(this.#owed);
    this.#owed.clear();
    for (let i = 0; i < owed.length; i++) if (this.#host.isLive(owed[i])) this.#host.fail(owed[i], error);
    this.#leaving = this.#leave({ reason, error }).finally(() => {
      this.#leaving = null;
    });
  }

  async #leave(info) {
    const { client, escalate } = this.#host;
    if (this.#onSignOut !== null) {
      const hook = Promise.resolve()
        .then(() => this.#onSignOut(client, info))
        .catch((error) => escalate(error, 'signout.hook'));
      await this.#bounded(hook);
    }
    this.#say('signed-out', 'listener.signed-out', info);
    if (this.#mode === 'close') void client.close();
  }

  // A sign-out hook is waited for, and not for good: one that itself awaits
  // `reauthenticate()` would wait for itself.
  #bounded(promise) {
    let timer = null;
    const late = new Promise((resolve) => {
      timer = setTimeout(resolve, this.#host.callTimeout);
    });
    return Promise.race([promise, late]).finally(() => clearTimeout(timer));
  }

  /** Settles once a sign-out in progress let go of the credential it had. */
  async settled() {
    if (this.#leaving !== null) await this.#bounded(this.#leaving);
  }

  /** A sign-in succeeded: what a sign-out and the breaker held back goes on. */
  signedIn() {
    this.#signedOut = false;
    this.#breakerUntil = 0;
    this.#generation++;
    this.#reopenOwed();
  }

  /** The connection is open again and every feed is about to be: none is owed any more. */
  reconnected() {
    this.#generation++;
    this.#forgetOwed();
  }

  /** The connection went, or the client closed: a run and its waits end with it. */
  disconnected() {
    this.#line?.abort();
    this.#line = null;
    clearTimeout(this.#timer);
    this.#timer = null;
  }

  #forgetOwed() {
    clearTimeout(this.#timer);
    this.#timer = null;
    this.#owed.clear();
  }
}

module.exports = { pause, Renewal };
