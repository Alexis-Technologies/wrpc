'use strict';

// A handler that runs in a group of threads, seen from the thread its call
// came to: that one keeps the connection and the whole lifecycle — hooks,
// rights, checks, queue, serialization — and sends the handler alone away.
//
// `runner(proc, label)` answers what a router's plan runs in the handler's
// place (bindHost in src/rpc/router.js). What the handler's context does over
// there — an event to its client, a room, a session's field, a stream — is
// done here, by the client that is here: it has one owner, and the thread
// asks (OPERATIONS).

const { types } = require('node:util');

const { ConfigError, ArgumentError, WrpcError } = require('../errors.js');
const { checkKeys } = require('../options.js');
const { Deque } = require('../deque.js');
const { tracked } = require('../rpc/subscriptions.js');
const { Moved } = require('./link.js');
const { describeError, restoreError, unavailable } = require('./errors.js');
const { isLocated, loadHandler, pathOf } = require('./files.js');
const { plainOf } = require('./values.js');
const JOB = require('./job.js');

const WORKER_KEYS = new Set(['group', 'exclusive', 'file', 'name']);

const noop = () => {};

// A group that knows better than its port why there is no thread said so.
const goneFor = (error) => (error.code === 503 ? error : unavailable('worker-lost', error));

// How a procedure's `worker` option reads: true, or an object.
const normalizeWorker = (value, label, isFeed) => {
  const said = value === true ? {} : value;
  if (typeof said !== 'object' || said === null || Array.isArray(said)) {
    throw new ConfigError(`${label}: worker must be true or an object { group, exclusive, file, name }`);
  }
  checkKeys(said, WORKER_KEYS, `${label}: worker`);
  const { group = null, exclusive = false, file = null, name = 'default' } = said;
  if (group !== null && typeof group !== 'string') throw new ConfigError(`${label}: worker.group must be a string`);
  if (typeof exclusive !== 'boolean') throw new ConfigError(`${label}: worker.exclusive must be a boolean`);
  if (typeof name !== 'string') throw new ConfigError(`${label}: worker.name must be a string`);
  if (exclusive && isFeed) {
    throw new ConfigError(`${label}: worker.exclusive is for a call: a subscription has no end to wait for`);
  }
  return { group, exclusive, file: file === null ? null : pathOf(file, `${label}: worker.file`), name };
};

// As the link posts it (`postValue`): a proxy in it is no reason to refuse it.
const isCloneable = (value) => {
  try {
    structuredClone(plainOf(value));
    return true;
  } catch {
    return false;
  }
};

// Which part of a call structured clone refused: the error by itself says
// "() => {} could not be cloned" and nothing of where that was.
const blameOf = (payload) => {
  const parts = { ...payload.context, args: payload.args };
  for (const part in parts) {
    if (!isCloneable(parts[part])) return part === 'args' ? 'its arguments' : `context.${part}`;
  }
  return 'something in it';
};

const uncloneable = (payload, target, error) =>
  new WrpcError(
    `${target} cannot be sent to a worker thread: ${blameOf(payload)} cannot be cloned — ${error.message}`,
    {
      code: 500,
      cause: error,
    },
  );

// Who the call runs as. Named by no function of the application's it is the
// state of a session itself, a proxy: the very copy there is of the client's
// own — a clone keeps the two one object, and the thread tells by that
// (WorkerContext) — and another one of a packet's credential.
const principalOf = ({ principal }, state, copy) => {
  if (principal === state) return copy;
  return types.isProxy(principal) ? plainOf(principal) : principal;
};

// What a handler reads of the client and its call, as plain values; `session`
// is the copy its job made of the client's (`Job#sessionNow`).
const contextOf = (context, session) => {
  const { client, http } = context;
  const state = context.session?.state ?? null;
  return {
    uuid: context.uuid,
    method: context.method,
    callMeta: context.callMeta,
    principal: principalOf(context, state, session?.state ?? null),
    state: context.state,
    meta: context.meta,
    session,
    client: {
      id: client.id,
      source: client.source,
      data: client.data,
      persistent: client.persistent,
      binary: client.binary,
      transportKind: client.transportKind,
      rooms: Array.from(client.rooms),
    },
    http: http === null ? null : { ...http, setHeader: undefined, status: undefined },
    instanceId: client.server?.instanceId ?? null,
  };
};

// The recipients a broadcast of the thread's names: rooms, and clients by id.
const broadcastOf = ({ client }, { rooms, except, isLocal }) => {
  const { server } = client;
  const excluded = [];
  for (let i = 0; i < except.length; i++) {
    const other = server.getClient(except[i]);
    if (other !== undefined) excluded.push(other);
  }
  let target = rooms === null ? server.except(...excluded) : server.to(...rooms).except(...excluded);
  if (isLocal && typeof target.local === 'function') target = target.local();
  return target;
};

const streamFacts = ({ id, name, size }) => ({ id, name, size });

// What a thread may have done for its handler, by name: `(job, ...args)`.
const OPERATIONS = {
  __proto__: null,
  emit: ({ context }, name, data, options) => context.client.sendEvent(name, data, options),
  ask: ({ context }, name, data, options) => context.client.ask(name, data, options),
  join: ({ context }, room) => context.client.join(room),
  leave: ({ context }, room) => context.client.leave(room),
  joinAs: ({ context }, room) => context.join(room),
  close: ({ context }) => context.client.close(),
  set: (job, key, value, index) => void (job.stateAt(index)[key] = value),
  unset: (job, key, index) => void delete job.stateAt(index)[key],
  header: ({ context }, name, value) => context.http.setHeader(name, value),
  status: ({ context }, code) => context.http.status(code),
  startSession: (job, token, data) => [job.context.client.startSession(token, data), job.sessionNow()],
  initializeSession: (job, token, data) => [job.context.client.initializeSession(token, data), job.sessionNow()],
  finalizeSession: async (job) => [await job.context.client.finalizeSession(), job.sessionNow()],
  restoreSession: async (job, token) => [await job.context.client.restoreSession(token), job.sessionNow()],
  broadcast: ({ context }, target, name, data, options) => broadcastOf(context, target).emit(name, data, options),
  broadcastAsk: ({ context }, target, name, data, options) => broadcastOf(context, target).ask(name, data, options),
  sendTo: ({ context }, id, name, data, options) => context.server.sendTo(id, name, data, options),
  createStream: (job, name, size) => job.keep(job.context.client.createStream(name, size)),
  getStream: (job, id) => job.keep(job.context.client.getStream(id)),
  watch: (job, id) => job.watch(id),
  unwatch: (job, id) => job.unwatch(id),
};

// `client.data` is a bag of the application's, and holds what it likes: a
// timer in it is no reason to refuse every call of that client. What cannot
// be cloned is left out of the copy — looked for only once a call was refused.
const openJob = (link, payload, moved) => {
  try {
    return link.open('job', payload, moved);
  } catch (error) {
    const client = payload.context?.client;
    if (error.name !== 'DataCloneError' || !client) throw error;
    const data = {};
    const keys = Object.keys(client.data);
    for (let i = 0; i < keys.length; i++) {
      const value = client.data[keys[i]];
      if (isCloneable(value)) data[keys[i]] = value;
    }
    client.data = data;
    return link.open('job', payload, moved);
  }
};

// The jobs of a link whose handlers may open a channel for a stream's bytes.
const jobsOf = new WeakMap();

const acceptStream = (link, channel, { job: id, stream }) => {
  const job = jobsOf.get(link).get(id);
  const kept = job?.streams.get(stream);
  if (kept === undefined) return channel.close(new ArgumentError(`Stream ${stream} is not this call's`));
  if (channel.kind === 'down') return sendDown(channel, kept);
  void readUp(channel, kept);
};

// Bytes a handler writes to its client: the thread is held back for as long
// as the client's own connection holds this end back.
const sendDown = (channel, stream) => {
  const onClose = () => channel.close(stream.error);
  stream.once('close', onClose);
  // What was on its way when the stream filled up is refused as well: one
  // 'drain' is waited for, however many writes were.
  let isHeld = false;
  const onDrain = () => {
    isHeld = false;
    channel.resume();
  };
  channel.onMessage = (type, bytes) => {
    if (type === JOB.BYTES) {
      if (stream.write(bytes) || stream.closed || isHeld) return;
      isHeld = true;
      channel.pause();
      stream.once('drain', onDrain);
      return;
    }
    if (type === JOB.FINISH) stream.end();
    else stream.terminate();
    stream.off('close', onClose);
    channel.close();
  };
  channel.onClose = (error) => {
    stream.off('close', onClose);
    if (error !== null) stream.terminate();
  };
};

// Bytes a client sends, on to the handler that reads them.
const readUp = async (channel, stream) => {
  let drained = null;
  channel.onDrain = () => drained?.();
  channel.onClose = (error) => {
    void stream.terminate(error?.message, error?.code);
    drained?.();
  };
  try {
    for await (const bytes of stream) {
      if (channel.write(JOB.BYTES, bytes) || channel.closed) continue;
      await new Promise((resolve) => {
        drained = resolve;
      });
    }
    channel.onClose = noop;
    channel.write(JOB.FINISH, '');
    channel.close();
  } catch (error) {
    channel.onClose = noop;
    channel.close(error);
  }
};

// One handler at work in another thread, at its caller's end.
class Job {
  #ticket;
  #channel = null;
  #signal;
  #onAbort;
  #watches = new Map();
  // The sessions the thread was handed the state of, in that order.
  #sessions = [];
  context;
  streams = new Map();
  // What the kind of the job makes of what the handler answers.
  onResult = noop;
  onValue = noop;
  onEnd = noop;
  onFailure = noop;

  constructor(ticket, context, signal) {
    this.#ticket = ticket;
    this.context = context;
    this.#signal = signal;
    this.#onAbort = () => this.cancel(signal.reason);
  }

  /** Opens the job in its thread; throws what makes it impossible. */
  open(payload, target, moved) {
    // Given up on between the ticket and here: its handler never starts, and
    // an aborted signal would not say so again.
    if (this.#signal?.aborted) {
      this.#ticket.release();
      throw this.#signal.reason;
    }
    const { link } = this.#ticket;
    let jobs = jobsOf.get(link);
    if (jobs === undefined) {
      jobs = new Map();
      jobsOf.set(link, jobs);
      link.onOpen = (channel, opened) => acceptStream(link, channel, opened);
    }
    try {
      this.#channel = openJob(link, payload, moved);
    } catch (error) {
      this.#ticket.release();
      throw error.name === 'DataCloneError' ? uncloneable(payload, target, error) : goneFor(error);
    }
    const { id } = this.#channel;
    jobs.set(id, this);
    this.#signal?.addEventListener('abort', this.#onAbort, { once: true });
    this.#channel.onMessage = (type, value) => this.#receive(type, value);
    this.#channel.onClose = (error) => {
      jobs.delete(id);
      this.#release();
      if (error !== null) this.onFailure(goneFor(error));
      for (const release of this.#watches.values()) release();
    };
  }

  // Its caller waits no more: the handler hears it, and the group finds out
  // whether the thread that runs it still hears anything.
  cancel(reason) {
    if (this.#channel === null || this.#channel.closed) return;
    this.#channel.write(JOB.CANCEL, describeError(reason));
    this.#ticket.overdue();
  }

  pause() {
    this.#channel?.pause();
  }

  resume() {
    this.#channel?.resume();
  }

  #release() {
    this.#signal?.removeEventListener('abort', this.#onAbort);
    this.#ticket.release();
  }

  #receive(type, value) {
    switch (type) {
      case JOB.VALUE:
        return this.onValue(value[0] === null ? value[1] : tracked(value[0], value[1]));
      case JOB.SAY:
        return this.#do(value[0], value[1]);
      case JOB.ASK:
        return void this.#answer(value[0], value[1], value[2]);
      case JOB.RESULT:
        this.#release();
        return this.onResult(value);
      case JOB.FAILURE:
        this.#release();
        return this.onFailure(restoreError(value));
      default:
        this.#release();
        return this.onEnd();
    }
  }

  // Unanswered: a failure is nobody's to catch over there, so it is said here.
  #do(name, args) {
    try {
      OPERATIONS[name](this, ...args);
    } catch (error) {
      const { client } = this.context;
      client.log.warn({ event: 'worker.operation', operation: name, method: this.context.method, err: error });
    }
  }

  async #answer(id, name, args) {
    let answer = [id, true, undefined];
    try {
      answer[2] = await OPERATIONS[name](this, ...args);
      this.#channel.send(JOB.ANSWER, answer);
    } catch (error) {
      answer = [id, false, describeError(error)];
      this.#channel.write(JOB.ANSWER, answer);
    }
  }

  /**
   * The session its client has now, for the thread: a copy of the state, and
   * the index what is set on that copy comes back under.
   */
  sessionNow() {
    const { session } = this.context;
    if (session === null) return null;
    let index = this.#sessions.indexOf(session);
    if (index < 0) index = this.#sessions.push(session) - 1;
    return { token: session.token, state: session.state ? { ...session.state } : null, index };
  }

  /**
   * The state a copy was made of, whoever the client is by now: a handler that
   * kept it across a sign-in used to write to the session of the next user. One
   * that is over saves nothing. A thread of 4.1.0 names none: the last.
   */
  stateAt(index = -1) {
    return this.#sessions.at(index).state;
  }

  /** A stream of the client's the handler works with, until it is over. */
  keep(stream) {
    this.streams.set(stream.id, stream);
    stream.once('close', () => this.streams.delete(stream.id));
    return streamFacts(stream);
  }

  watch(id) {
    const ended = (reason) => {
      this.#watches.delete(id);
      if (!this.#channel.closed) this.#channel.write(JOB.UNWATCHED, [id, describeError(reason)]);
    };
    try {
      const onAdmitted = (principal) => void this.#channel.send(JOB.WATCHED, [id, principal]);
      const { signal, release } = this.context.watch(onAdmitted);
      if (signal.aborted) return ended(signal.reason);
      this.#watches.set(id, release);
      signal.addEventListener('abort', () => ended(signal.reason), { once: true });
    } catch (error) {
      ended(error);
    }
  }

  unwatch(id) {
    this.#watches.get(id)?.();
    this.#watches.delete(id);
  }
}

// What crosses to the thread, and what in it is moved rather than copied.
const payloadOf = (call, context, args, more) => {
  const isMoved = args instanceof Moved;
  const payload = { trace: null, ...call, ...more, args: isMoved ? args.value : args, context };
  return { payload, moved: isMoved ? args.transfer : undefined };
};

// The trace this call is part of, for a span of the handler's own.
const traceOf = (otel) => {
  if (!otel?.enabled || typeof otel.inject !== 'function') return null;
  const carrier = {};
  otel.inject(carrier);
  return carrier;
};

const runCall = async (pool, call, context, args) => {
  const { signal } = context;
  const ticket = await pool.claim({ use: 'call', exclusive: call.isExclusive, signal });
  const job = new Job(ticket, context, signal);
  // Settled by the handler's end and nothing else, as a handler's own promise
  // is: the slot of the procedure's queue is held for as long.
  const answered = new Promise((resolve, reject) => {
    job.onResult = resolve;
    job.onFailure = reject;
  });
  const { payload, moved } = payloadOf(call, contextOf(context, job.sessionNow()), args);
  payload.trace = traceOf(context.client.otel);
  job.open(payload, call.target, moved);
  return answered;
};

const runFeed = async function* (pool, call, context, args, options) {
  const { signal } = context;
  const ticket = await pool.claim({ use: 'feed', signal });
  if (signal?.aborted) return void ticket.release();
  const job = new Job(ticket, context, signal);
  const values = new Deque();
  // `isLeft`: unsubscribed, and what still waits is nobody's.
  const state = { isOver: false, isLeft: false, error: null, wake: noop };
  const over = (error = null) => {
    state.isOver = true;
    state.error = error;
    state.wake();
  };
  // The values that wait are bounded by the window of the channel: the thread
  // is not answered for while any do.
  job.onValue = (value) => {
    values.push(value);
    job.pause();
    state.wake();
  };
  job.onEnd = over;
  job.onFailure = over;
  // An unsubscribe ends it here at once, whatever the handler makes of it.
  const onAbort = () => {
    state.isLeft = true;
    over();
  };
  signal?.addEventListener('abort', onAbort, { once: true });
  const { payload, moved } = payloadOf(call, contextOf(context, job.sessionNow()), args, {
    options: { lastEventId: options.lastEventId },
  });
  payload.trace = traceOf(context.client.otel);
  try {
    job.open(payload, call.target, moved);
    for (;;) {
      while (values.length > 0 && !state.isLeft) yield values.shift();
      if (state.isOver) break;
      job.resume();
      await new Promise((resolve) => {
        state.wake = resolve;
      });
    }
    if (state.error !== null) throw state.error;
  } finally {
    signal?.removeEventListener('abort', onAbort);
    if (!state.isOver) job.cancel(signal?.aborted ? signal.reason : new WrpcError('The feed was left', { code: 499 }));
    job.resume();
  }
};

/**
 * What `workers` runs a procedure by, or null for one of this very group:
 * then its handler is here. `own` is the group of this thread, if it is one.
 */
const createRunner = (workers, own, proc, label) => {
  const isFeed = proc.subscription;
  const { group: named, exclusive, file, name } = normalizeWorker(proc.worker, label, isFeed);
  const group = named ?? workers.defaultGroup(label);
  // A thread's own procedures are there, but a file may be no less missing.
  if (group !== own || file !== null) workers.expect(group, { target: label, isFeed, file, name });
  if (group === own) return runHere(proc, file, name, isFeed);
  const pool = workers.pool(group);
  const call = { target: label, file, name, isFeed, isExclusive: exclusive, isBare: false, options: null };
  if (isFeed) return (context, args, options) => runFeed(pool, call, context, args, options);
  return (context, args) => runCall(pool, call, context, args);
};

// In a thread of the very group: the handler, or the file's. A result with
// something to move has nowhere to move it to.
const runHere = (proc, file, name, isFeed) => {
  const load = file === null ? null : () => loadHandler(file, name);
  if (!isFeed) {
    return async (context, args) => {
      const handler = load === null ? null : await load();
      const value = await (handler === null ? proc.handler(context, args) : handler(context, args));
      return value instanceof Moved ? value.value : value;
    };
  }
  if (load === null) return null;
  return async function* (context, args, options) {
    const handler = await load();
    yield* handler(context, args, options);
  };
};

/**
 * Runs `target` — a procedure of the group's router, or `{ file, name }` —
 * for the code of this thread, and not for a client: its arguments are
 * checked, and no hook, right or queue stands in front of it.
 */
const runTarget = async (pool, target, args, { signal = null, timeout = 0, exclusive } = {}) => {
  const isFile = typeof target === 'object' && target !== null;
  if (isFile ? typeof target.file !== 'string' : typeof target !== 'string') {
    throw new ArgumentError("run: target must be 'unit/method' or { file, name }");
  }
  if (isFile && !isLocated(target.file)) throw new ArgumentError('run: file must be an absolute path or a file: URL');
  if (!(Number.isInteger(timeout) && timeout >= 0 && timeout < 2 ** 31)) {
    throw new ArgumentError('run: timeout must be a number of milliseconds');
  }
  const label = isFile ? target.file : target;
  const call = {
    target: label,
    file: isFile ? target.file : null,
    name: isFile ? (target.name ?? 'default') : 'default',
    isFeed: false,
    isExclusive: exclusive ?? false,
    isBare: true,
    options: null,
  };
  const controller = new AbortController();
  // Here, and not behind the wait for a thread: what is active now is whose work it is.
  const trace = pool.carrier?.() ?? null;
  const giveUp = () => controller.abort(signal.reason);
  if (signal?.aborted) throw signal.reason;
  signal?.addEventListener('abort', giveUp, { once: true });
  const late = () => controller.abort(new WrpcError('Worker timeout', { code: 408, expose: true }));
  const timer = timeout > 0 ? setTimeout(late, timeout) : null;
  // Whoever gave up is told at once; the handler ends when it does.
  const aborted = new Promise((_resolve, reject) => {
    controller.signal.addEventListener('abort', () => reject(controller.signal.reason), { once: true });
  });
  try {
    return await Promise.race([aborted, runBare(pool, { ...call, trace }, args, controller.signal)]);
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener('abort', giveUp);
  }
};

const runBare = async (pool, call, args, signal) => {
  const ticket = await pool.claim({ use: 'call', exclusive: call.isExclusive, signal });
  const job = new Job(ticket, null, signal);
  const answered = new Promise((resolve, reject) => {
    job.onResult = resolve;
    job.onFailure = reject;
  });
  const { payload, moved } = payloadOf(call, null, args);
  job.open(payload, call.target, moved);
  return answered;
};

module.exports = { traceOf, createRunner, runTarget };
