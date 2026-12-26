'use strict';

// A handler at work in a thread of a group, for a call that came to another:
// its context, and the loop around it. What the context holds are copies;
// what it does is asked of the thread that has the client (handlers.js).
// Where the original answers at once, these answer a promise: the client is
// a thread away.

const { ArgumentError, ClosedError, WrpcError } = require('../errors.js');
const { Emitter } = require('../utils.js');
const { WrpcReadable, WrpcWritable } = require('../streams.js');
const { isError } = require('../rpc/errors.js');
const { runValidator } = require('../rpc/router.js');
const { parseTarget } = require('../rpc/dispatcher.js');
const { isTracked } = require('../rpc/subscriptions.js');
const { Moved } = require('./link.js');
const { describeError, restoreError } = require('./errors.js');
const { loadHandler } = require('./files.js');
const JOB = require('./job.js');

const noop = () => {};

const elsewhere = (what) => new WrpcError(`${what} is not available in a worker thread`, { code: 500 });

const needsConnection = (what) => new WrpcError(`Can't ${what} http transport`, { code: 400, expose: true });

// The state of a session: what is set on it here is set there before the call
// is answered — on the session it is a copy of, by its index, whichever the
// client has by then.
const stateOf = ({ state, index }, job) =>
  new Proxy(state, {
    set: (target, key, value) => {
      job.say('set', [key, value, index]);
      Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
      return true;
    },
    deleteProperty: (target, key) => {
      if (!Object.hasOwn(target, key)) return true;
      job.say('unset', [key, index]);
      return Reflect.deleteProperty(target, key);
    },
  });

// The transport a WrpcWritable of this thread writes to: the channel of its
// stream. The stream was announced where its client is, so what is left of
// the protocol here are its bytes and its end.
class StreamTransport extends Emitter {
  #channel;
  #skip;

  constructor(channel, id) {
    super({ maxListeners: Infinity });
    this.#channel = channel;
    // A chunk is written with its stream's id in front of it.
    this.#skip = 1 + Buffer.byteLength(id);
    channel.onDrain = () => void this.emit('drain');
  }

  write(chunk) {
    return this.#channel.write(JOB.BYTES, chunk.subarray(this.#skip));
  }

  send({ status }) {
    if (status === undefined) return;
    this.#channel.write(status === 'end' ? JOB.FINISH : JOB.TERMINATE, '');
  }
}

class WorkerBroadcast {
  #job;
  #target;

  constructor(job, target) {
    this.#job = job;
    this.#target = target;
  }

  to(...rooms) {
    return new WorkerBroadcast(this.#job, { ...this.#target, rooms: (this.#target.rooms ?? []).concat(rooms) });
  }

  except(...clients) {
    const except = this.#target.except.slice();
    for (let i = 0; i < clients.length; i++) except.push(clients[i].id);
    return new WorkerBroadcast(this.#job, { ...this.#target, except });
  }

  local() {
    return new WorkerBroadcast(this.#job, { ...this.#target, isLocal: true });
  }

  emit(name, data, options = null) {
    return this.#job.ask('broadcast', [this.#target, name, data, options]);
  }

  ask(name, data, options = {}) {
    return this.#job.ask('broadcastAsk', [this.#target, name, data, options]);
  }
}

const EVERYONE = Object.freeze({ rooms: null, except: Object.freeze([]), isLocal: false });

class WorkerServer {
  #job;
  instanceId;

  constructor(job, instanceId) {
    this.#job = job;
    this.instanceId = instanceId;
  }

  to(...rooms) {
    return new WorkerBroadcast(this.#job, EVERYONE).to(...rooms);
  }

  except(...clients) {
    return new WorkerBroadcast(this.#job, EVERYONE).except(...clients);
  }

  broadcast(name, data) {
    return new WorkerBroadcast(this.#job, EVERYONE).emit(name, data);
  }

  sendTo(id, name, data, options = {}) {
    return this.#job.ask('sendTo', [id, name, data, options]);
  }

  get clients() {
    throw elsewhere('context.server.clients');
  }

  getClient() {
    throw elsewhere('context.server.getClient()');
  }
}

class WorkerClient {
  #job;
  #rooms;

  constructor(job, { id, source, data, persistent, binary, transportKind, rooms }) {
    this.#job = job;
    this.id = id;
    this.source = source;
    // Written to, it would change nothing where the client is.
    this.data = Object.freeze(data);
    this.persistent = persistent;
    this.binary = binary;
    this.transportKind = transportKind;
    this.#rooms = rooms;
  }

  get session() {
    return this.#job.context.session;
  }

  /** The rooms it was in as the call began, and those this call joined or left. */
  get rooms() {
    return new Set(this.#rooms);
  }

  in(room) {
    return this.#rooms.includes(room);
  }

  sendEvent(name, data, options = null) {
    if (!this.persistent) throw needsConnection('send wrpc event to');
    this.#job.say('emit', [name, data, options]);
  }

  ask(name, data, options = {}) {
    return this.#job.ask('ask', [name, data, options]);
  }

  async join(room) {
    return this.entered(room, await this.#job.ask('join', [room]));
  }

  async leave(room) {
    const isLeft = await this.#job.ask('leave', [room]);
    const index = this.#rooms.indexOf(room);
    if (index >= 0) this.#rooms.splice(index, 1);
    return isLeft;
  }

  /** The context's: a room was joined. */
  entered(room, isNew) {
    if (!this.#rooms.includes(room)) this.#rooms.push(room);
    return isNew;
  }

  startSession(token, data = {}) {
    return this.#job.renew('startSession', [token, data]);
  }

  initializeSession(token, data = {}) {
    return this.#job.renew('initializeSession', [token, data]);
  }

  finalizeSession() {
    return this.#job.renew('finalizeSession', []);
  }

  restoreSession(token) {
    return this.#job.renew('restoreSession', [token]);
  }

  createStream(name, size) {
    return this.#job.createStream(name, size);
  }

  getStream(id) {
    return this.#job.getStream(id);
  }

  close() {
    this.#job.say('close', []);
  }

  // The rest of a Client is where the client is.
  on() {
    throw elsewhere('context.client.on()');
  }

  once() {
    throw elsewhere('context.client.once()');
  }

  send() {
    throw elsewhere('context.client.send()');
  }
}

// `context.http` of an endpoint's call.
const httpOf = (http, job) => {
  if (http === null) return null;
  http.setHeader = (name, value) => job.say('header', [name, value]);
  http.status = (code) => job.say('status', [code]);
  return http;
};

class WorkerContext {
  #job;
  #log = null;
  #host;

  constructor(job, host, procedure, given) {
    this.#job = job;
    this.#host = host;
    const { uuid, method, callMeta, principal, state, meta, session, client, http, instanceId } = given;
    this.client = client === null ? null : new WorkerClient(job, client);
    this.server = client === null ? null : new WorkerServer(job, instanceId);
    this.state = state;
    this.signal = job.signal;
    this.method = method;
    this.procedure = procedure;
    this.callMeta = Object.freeze(callMeta);
    // A clone has the prototype every object has, and these are keyed by the peer.
    const headers = Object.freeze({ __proto__: null, ...meta.headers });
    this.meta = Object.freeze({ ...meta, headers });
    this.http = httpOf(http, job);
    this.uuid = uuid;
    // The host's request — fastify's — is an object of the other thread's.
    this.request = null;
    this.session = null;
    this.renew(session);
    // One object there is one here: what is set on it is set on the session.
    const isOwn = session !== null && principal === session.state;
    this.principal = isOwn ? this.session.state : principal;
  }

  get role() {
    return 'handler';
  }

  get log() {
    return (this.#log ??= this.#host.log.child({ callId: this.uuid, peer: this.client?.source }));
  }

  /** The job's: the client has another session, or none. */
  renew(session) {
    if (session === null) this.session = null;
    else {
      const state = session.state === null ? null : stateOf(session, this.#job);
      this.session = { token: session.token, state };
    }
  }

  async join(room) {
    return this.client.entered(room, await this.#job.ask('joinAs', [room]));
  }

  watch(onAdmitted = null) {
    if (onAdmitted !== null && typeof onAdmitted !== 'function') {
      throw new ArgumentError('Context.watch: onAdmitted must be a function');
    }
    return this.#job.watch(onAdmitted);
  }
}

// What a context is of a call nobody's client made (`pool.run()`).
const bareContext = (target) => ({
  uuid: null,
  method: target,
  callMeta: {},
  principal: null,
  state: {},
  meta: { data: {}, headers: {}, declared: [], url: '', remoteAddress: '', protocol: '' },
  session: null,
  client: null,
  http: null,
  instanceId: null,
});

// One handler at work, at the thread's end.
class ThreadJob {
  #host;
  #link;
  #channel;
  #controller = new AbortController();
  #asked = new Map();
  #watches = new Map();
  #sequence = 0;
  // What still runs of a call that was answered: the streams it left open and
  // the watches it did not let go of. The channel stays until none is left.
  #held = 0;
  #isAnswered = false;
  #isBlocked = false;
  #wake = noop;
  context = null;

  constructor(host, link, channel) {
    this.#host = host;
    this.#link = link;
    this.#channel = channel;
    channel.onMessage = (type, value) => this.#receive(type, value);
    channel.onDrain = () => {
      this.#isBlocked = false;
      this.#wake();
    };
    channel.onClose = (error) => this.#over(error ?? new ClosedError('The call is over'));
  }

  get signal() {
    return this.#controller.signal;
  }

  #over(error) {
    this.#controller.abort(error);
    for (const { reject } of this.#asked.values()) reject(error);
    this.#asked.clear();
    for (const { controller } of this.#watches.values()) controller.abort(error);
    this.#watches.clear();
    this.#wake();
  }

  #receive(type, value) {
    if (type === JOB.CANCEL) {
      this.#controller.abort(restoreError(value));
      return void this.#wake();
    }
    const id = value[0];
    if (type === JOB.WATCHED) return void this.#watches.get(id)?.onAdmitted?.(value[1]);
    if (type === JOB.UNWATCHED) {
      const watch = this.#watches.get(id);
      if (this.#watches.delete(id)) this.#letGo();
      return void watch?.controller.abort(restoreError(value[1]));
    }
    const asked = this.#asked.get(id);
    this.#asked.delete(id);
    if (value[1]) asked?.resolve(value[2]);
    else asked?.reject(restoreError(value[2]));
  }

  /** Has the client's thread do something, unanswered. */
  say(name, args) {
    if (this.#channel.closed) throw new ClosedError('The call is over: context.watch() is what outlives it');
    this.#channel.send(JOB.SAY, [name, args]);
  }

  ask(name, args) {
    if (this.#channel.closed) return Promise.reject(new ClosedError('The call is over'));
    const id = ++this.#sequence;
    const asked = new Promise((resolve, reject) => {
      this.#channel.send(JOB.ASK, [id, name, args]);
      this.#asked.set(id, { resolve, reject });
    });
    // `emit()` and `join()` answered at once for years: a handler that does
    // not wait for one must not go down for its refusal.
    asked.catch(noop);
    return asked;
  }

  // The session calls answer with the session there is after them.
  async renew(name, args) {
    const answer = await this.ask(name, args);
    this.context.renew(answer[1]);
    return answer[0];
  }

  watch(onAdmitted) {
    // Between its tasks a thread of Piscina stands still, and hears nothing.
    if (this.#link.isBrief) {
      const message = 'context.watch() needs a thread that stays: a task of Piscina ends with its call';
      throw new WrpcError(message, { code: 500 });
    }
    const id = ++this.#sequence;
    const controller = new AbortController();
    this.#watches.set(id, { controller, onAdmitted });
    this.#held++;
    this.say('watch', [id]);
    const release = () => {
      if (!this.#watches.delete(id)) return;
      if (!this.#channel.closed) this.say('unwatch', [id]);
      this.#letGo();
    };
    return { signal: controller.signal, release };
  }

  async createStream(name, size) {
    const { id } = await this.ask('createStream', [name, size]);
    const channel = this.#link.open('down', { job: this.#channel.id, stream: id });
    const writable = new WrpcWritable(id, name, size, new StreamTransport(channel, id));
    this.#held++;
    const over = this.#host.streaming();
    channel.onClose = (error) => {
      over();
      // Its reader let go of it, or the connection is gone: the writer stops.
      if (!writable.closed) writable.cancel(error ?? new ClosedError('The stream is over'));
      this.#letGo();
    };
    return writable;
  }

  async getStream(id) {
    const { name, size } = await this.ask('getStream', [id]);
    const readable = new WrpcReadable(id, name, size);
    // The channel waits with it: a chunk that has to is no failure.
    readable.maxWaiting = Infinity;
    const channel = this.#link.open('up', { job: this.#channel.id, stream: id });
    this.#held++;
    const over = this.#host.streaming();
    readable.onCancel = (reason) =>
      channel.close(reason ?? new WrpcError('The stream is no longer read', { code: 499 }));
    channel.onMessage = (type, bytes) => {
      if (type === JOB.FINISH) return void readable.end().catch(noop);
      const taken = readable.push(bytes);
      if (readable.waiting === 0) return void taken.catch(noop);
      channel.pause();
      taken.then(() => readable.waiting === 0 && channel.resume(), noop);
    };
    channel.onClose = (error) => {
      over();
      if (error !== null) readable.fail(error.message, typeof error.code === 'number' ? error.code : 500);
      this.#letGo();
    };
    return readable;
  }

  #letGo() {
    this.#held--;
    this.#rest();
  }

  // Answered, and nothing of it runs any more.
  #rest() {
    if (this.#isAnswered && this.#held === 0) this.#channel.close();
  }

  #answer(send) {
    if (this.#channel.closed) return;
    try {
      send();
    } catch (error) {
      const reason = new WrpcError(`The result cannot be sent back from a worker thread: ${error.message}`, {
        code: 500,
        cause: error,
      });
      this.#channel.write(JOB.FAILURE, describeError(reason));
    }
    this.#isAnswered = true;
    this.#rest();
  }

  result(value) {
    this.#answer(() => {
      if (value instanceof Moved) this.#channel.send(JOB.RESULT, value.value, value.transfer);
      else this.#channel.send(JOB.RESULT, value);
    });
  }

  failure(error) {
    this.#answer(() => this.#channel.write(JOB.FAILURE, describeError(error)));
  }

  end() {
    this.#answer(() => this.#channel.write(JOB.END, ''));
  }

  /** One value of a feed; answers a promise while the reader is behind. */
  value(given) {
    const isMoved = given instanceof Moved;
    const value = isMoved ? given.value : given;
    const said = isTracked(value) ? [value.id, value.data] : [null, value];
    if (!this.#channel.send(JOB.VALUE, said, isMoved ? given.transfer : undefined)) this.#isBlocked = true;
    if (!this.#isBlocked || this.#channel.closed) return null;
    return new Promise((resolve) => {
      this.#wake = resolve;
    });
  }

  /** What was said reaches the other thread even if this one stops here. */
  flush() {
    this.#link.flush();
  }
}

// `unit/method`, `unit.v2/method`, `unit/on.event`, `unit/consumes.queue`: the
// labels a router gives its procedures.
const procedureAt = (router, target) => {
  const { unit, version, name = '' } = parseTarget(target);
  if (name.startsWith('on.')) return router.getEventHandler(unit, version, name.slice(3));
  if (name.startsWith('consumes.')) return router.getConsumer(unit, version, name.slice(9));
  return router.getProcedure(unit, version, name);
};

// What is wrong with one thing that is meant to run here, or null.
const missingOf = async (router, { target, isFeed, file = null, name }) => {
  if (file !== null) {
    try {
      await loadHandler(file, name);
      return null;
    } catch (error) {
      return `the file of '${target}' does not load: ${error.message}`;
    }
  }
  if (router === null) return 'it has no router';
  const proc = procedureAt(router, target);
  if (proc === null) return `it holds no procedure '${target}'`;
  return proc.subscription === isFeed ? null : `'${target}' is a ${proc.subscription ? 'feed' : 'call'} there`;
};

/** What a thread lacks of what others mean to run in it, as a sentence each; `router` is null in one without. */
const missingIn = async (router, expected) => {
  const missing = new Set();
  for (let i = 0; i < expected.length; i++) {
    const said = await missingOf(router, expected[i]);
    if (said !== null) missing.add(said);
  }
  return Array.from(missing);
};

const findHandler = async (host, { target, file, name, isFeed, isBare }) => {
  if (file !== null) return { proc: null, handler: await loadHandler(file, name) };
  const router = host.rpc?.router;
  const proc = router ? procedureAt(router, target) : null;
  if (proc === null) {
    throw new WrpcError(`The worker group '${host.group}' holds no procedure '${target}'`, { code: 500 });
  }
  if (proc.subscription !== isFeed) {
    const message = `'${target}' is a ${proc.subscription ? 'subscription' : 'call'} in the worker group '${host.group}'`;
    throw new WrpcError(message, { code: isBare ? 400 : 500 });
  }
  return { proc, handler: (context, args, options) => proc.handler(context, args, options) };
};

// The arguments of a call from code are a contract like any others.
const checked = async (host, proc, args, context) => {
  const validate = proc === null ? null : (host.rpc.router.compiledFor(proc)?.input ?? null);
  if (validate === null) return args;
  try {
    return await runValidator(validate, args, context);
  } catch (error) {
    throw new WrpcError(`Invalid arguments: ${error.message}`, {
      code: 400,
      details: error.details,
      expose: true,
      cause: error,
    });
  }
};

const pump = async (job, source) => {
  if (typeof source?.[Symbol.asyncIterator] !== 'function') {
    throw new WrpcError('Subscription handler must return an async iterable', { code: 500, expose: true });
  }
  for await (const value of source) {
    if (job.signal.aborted) return;
    const drained = job.value(value);
    if (drained !== null) await drained;
    if (job.signal.aborted) return;
  }
};

/** The host's: runs one handler for a call of another thread. */
const serveJob = async (host, link, channel, payload) => {
  const job = new ThreadJob(host, link, channel);
  const { target, isFeed, isExclusive, isBare, options, trace } = payload;
  const watched = isFeed || isExclusive ? null : host.watching(target);
  try {
    const { proc, handler } = await findHandler(host, payload);
    const context = new WorkerContext(job, host, proc, isBare ? bareContext(target) : payload.context);
    job.context = context;
    const args = isBare ? await checked(host, proc, payload.args, context) : payload.args;
    if (isFeed) {
      const { signal } = job;
      // One span for as long as it runs, as the feed's own is where its client is.
      await host.traced(`${target} subscribe`, trace, () => pump(job, handler(context, args, { ...options, signal })));
      return void job.end();
    }
    const result = await host.traced(target, trace, () => handler(context, args));
    if (isError(result)) throw result;
    job.result(result);
  } catch (error) {
    job.failure(error);
  } finally {
    watched?.();
    job.flush();
  }
};

module.exports = { missingIn, serveJob };
