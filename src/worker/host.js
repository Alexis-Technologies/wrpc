'use strict';

// The inside of a thread: what serveWorker() answers with, and the file of a
// group exports.
//
//   module.exports = serveWorker({ router });              // answers calls and connections
//   module.exports = serveWorker((host) => new Server(…)); // builds what it likes, told where it is
//
// The thread says nothing of its own accord. The group asks it, over its
// link: `load` (build what the file describes), `check` (does the router hold
// what others mean to run here), `ready` (the process is up — listen, if you
// do), `stop`; `peer` hands it the port of another thread that will ask too.

const { pathToFileURL } = require('node:url');
const { isMainThread, parentPort, threadId } = require('node:worker_threads');

const { ConfigError, ProtocolError } = require('../errors.js');
const { NO_KEYS } = require('../options.js');
const { rpcOf } = require('../rpc/core.js');
const { codeOf, lineLevels } = require('../rpc/errors.js');
const { createLoggerWriter } = require('../logging.js');
const { Link, LINK_VERSION } = require('./link.js');
const { RemoteWorkers } = require('./remote.js');
const { serveSession, serveRequest } = require('./transport.js');
const { missingIn, serveJob } = require('./context.js');
const { StreamHost, servePost, sharedOf } = require('./shared.js');

const ENTRY = Symbol.for('wrpc.workerEntry');
const THREAD_MESSAGE = 'wrpc:thread';
// What serveWorker() reads itself; the rest are options of the RpcServer.
const OWN_KEYS = new Set(['onStop', 'rpc']);
// What another thread may open a channel for.
const SERVED = { __proto__: null, session: serveSession, request: serveRequest, job: serveJob, post: servePost };

// How long a thread may be held by one call that shares it before that is
// said, and how often it is looked at while such calls run.
const BLOCKED_MS = 200;
const LOOK_MS = 50;
// How many procedures are remembered to have been named for it.
const MAX_NAMED = 1024;
// The kind of a handler's span: INTERNAL, the call's own is the server's.
const SPAN_KIND_INTERNAL = 0;

// Set in a thread that entry.js started: the file's export is taken from
// there, and serveWorker() has nobody to listen to by itself.
let isDriven = false;

const noop = () => {};

const hasMethod = (value, name) => typeof value?.[name] === 'function';

class WorkerHost {
  #given;
  // The threads that ask this one over a port of their own.
  #peers = new Set();
  // The console until the core of the thread has a word on it.
  #log = createLoggerWriter(globalThis.console);
  // What the factory answered — anything with listen() and close() — or null.
  #server = null;
  #onStop = null;
  // Whether the core is the application's own, and so not this host's to close.
  #isGiven = false;
  /** The core that answers what is asked of this thread, or null. */
  rpc = null;
  group = '';
  slot = 0;
  /** Where the server of this thread is to listen — options of it — or null in a group that does not. */
  listen = null;
  /** The groups of the process, this one's among them. */
  workers = null;
  /** What a server here has in common with those of the other threads: options of it. */
  shared = null;
  // The calls that share the thread now, by their targets, and when its loop
  // last turned.
  #sharing = new Map();
  #turnedAt = 0;
  #looking = null;
  #levels = lineLevels(undefined, MAX_NAMED);
  // The streams that handlers of other threads' calls have open, and who
  // waits for the last of them.
  #streams = 0;
  #onStreamed = null;

  constructor(given) {
    this.#given = given;
  }

  async load(link, init) {
    this.group = init.group;
    this.slot = init.slot;
    this.listen = init.listen ?? null;
    this.workers = new RemoteWorkers(link, init, this);
    // A task of Piscina is no place for a server.
    if (link !== null) this.shared = sharedOf(link, init, this);
    const given = this.#given;
    const built = typeof given === 'function' ? await given(this) : given;
    if (hasMethod(built, 'listen')) {
      this.#server = built;
      this.rpc = built.rpc ?? null;
    } else if (this.listen === null) this.#serve(built);
    else throw new ConfigError('a group with listen needs a function that answers a server: listen() and close()');
    // What the application told its server to write to is where all of this
    // thread's is written: a handler's `context.log`, the lines of wRPC.
    if (this.rpc?.log !== undefined) this.#log = createLoggerWriter(this.rpc.log);
    if (link !== null) link.log = this.#log;
    if (link !== null && this.rpc !== null) this.rpc.streamHost = new StreamHost(link, this.workers);
    if (link !== null) link.onOpen = (channel, payload) => this.open(link, channel, payload);
    return { version: LINK_VERSION, threadId, expected: this.workers.expected };
  }

  /** What others mean to run here, and this thread does not hold. */
  check(expected) {
    return missingIn(this.rpc?.router ?? null, expected);
  }

  /** Another thread of the process will ask this one too, over a port of its own. */
  peer({ port }) {
    const link = new Link(port, { logger: this.#log });
    link.onOpen = (channel, payload) => this.open(link, channel, payload);
    link.onClose = () => this.#peers.delete(link);
    this.#peers.add(link);
  }

  /**
   * Its group let go of it. The end of a thread closes what it has to others;
   * a host in the thread that created the groups has none, and each port two
   * of them had between them held the process.
   */
  leave() {
    for (const link of Array.from(this.#peers)) link.close();
    this.workers?.leave();
  }

  /** Serves what another thread opened a channel for. */
  open(link, channel, payload) {
    try {
      const serve = SERVED[channel.kind];
      if (serve === undefined) throw new ProtocolError(`Nobody serves '${channel.kind}' in a thread`);
      // A handler of a file needs no router; everything else is the core's.
      if (this.rpc === null && channel.kind !== 'job') {
        throw new ConfigError(`The worker group '${this.group}' has no router: its function answered no wRPC server`);
      }
      void serve(this, link, channel, payload);
    } catch (error) {
      channel.close(error);
    }
  }

  #serve(options) {
    if (typeof options !== 'object' || options === null) {
      throw new ConfigError('serveWorker: options, or something with listen() and close(), are required');
    }
    const { onStop = null, rpc = null } = options;
    if (onStop !== null && typeof onStop !== 'function') {
      throw new ConfigError('serveWorker: onStop must be a function');
    }
    this.#onStop = onStop;
    this.#isGiven = rpc !== null;
    const own = this.#isGiven ? options : { workers: this.workers, ...options };
    this.rpc = rpcOf(own, OWN_KEYS, NO_KEYS, 'serveWorker: options');
  }

  get log() {
    return this.#log;
  }

  /** Runs a handler in a span of its own, a child of the call's in the other thread. */
  traced(target, trace, run) {
    const otel = this.rpc?.otel;
    if (trace === null || !otel?.enabled) return run();
    const span = {
      name: target,
      kind: SPAN_KIND_INTERNAL,
      attributes: { 'wrpc.worker.group': this.group },
      carrier: trace,
    };
    return otel.withMessagingSpan(span, async (handle) => {
      try {
        return await run();
      } catch (error) {
        otel.recordError(handle, error, codeOf(error));
        throw error;
      } finally {
        otel.endSpan(handle);
      }
    });
  }

  /**
   * A call that shares this thread begins; answers what ends it. One that
   * holds the thread instead held every other one up, and says so: it wants
   * `exclusive: true`.
   */
  watching(target) {
    const id = Symbol(target);
    if (this.#sharing.size === 0) {
      this.#turnedAt = performance.now();
      this.#looking = setInterval(() => this.#look(), LOOK_MS);
      this.#looking.unref();
    }
    this.#sharing.set(id, target);
    return () => {
      this.#look();
      this.#sharing.delete(id);
      if (this.#sharing.size === 0) clearInterval(this.#looking);
    };
  }

  // As a call ends as well as by the timer: what held the loop up has often
  // ended by the time it turns.
  #look() {
    const now = performance.now();
    const ms = Math.round(now - this.#turnedAt) - LOOK_MS;
    this.#turnedAt = now;
    if (ms < BLOCKED_MS) return;
    const targets = Array.from(new Set(this.#sharing.values()));
    // By each of them and not by the mix, which is another one nearly every
    // time: aloud where it names somebody it has not named for a while.
    let level = 'debug';
    for (let i = 0; i < targets.length; i++) if (this.#levels(targets[i]) === 'warn') level = 'warn';
    this.#log[level]({ event: 'worker.blocked', group: this.group, slot: this.slot, ms, targets });
  }

  /** Has the server listen, and answers where it does, if it says. */
  async ready() {
    if (this.#server === null) return null;
    await this.#server.listen();
    const address = this.#server.address?.();
    return typeof address === 'object' ? address : null;
  }

  /** A handler's: it opened a stream of its client's; answers what says that it is over. */
  streaming() {
    this.#streams++;
    return () => {
      this.#streams--;
      if (this.#streams === 0) this.#onStreamed?.();
    };
  }

  // A call is answered, and what its handler left open goes on: a thread that
  // was let go of cut the downloads of clients who had not gone anywhere.
  async #streamed(drain) {
    if (this.#streams === 0 || drain === 0) return;
    let timer = null;
    await new Promise((resolve) => {
      this.#onStreamed = resolve;
      timer = setTimeout(resolve, drain);
    });
    clearTimeout(timer);
  }

  async stop({ drain = 0 } = {}) {
    const streamed = this.#streamed(drain);
    if (this.#server !== null) {
      await this.#server.close({ drain });
      return streamed;
    }
    if (!this.#isGiven) await this.rpc.drain(drain);
    await streamed;
    if (!this.#isGiven) await this.rpc.close();
    if (this.#onStop !== null) await this.#onStop();
  }
}

class WorkerEntry {
  #given;

  constructor(given) {
    this.#given = given;
  }

  get [ENTRY]() {
    return true;
  }

  /** Answers a group over `port`, as a thread of its own would. */
  attach(port) {
    return answerOn(port, () => this);
  }

  /** The host of one thread. */
  host() {
    return new WorkerHost(this.#given);
  }
}

const isEntry = (value) => value?.[ENTRY] === true;

/** What the file of a group exports: `module.exports`, or the default export of an ES module. */
const loadEntry = async (file) => {
  if (typeof file !== 'string') throw new ConfigError('The group gave this thread no file to load');
  const loaded = await import(pathToFileURL(file).href);
  const found = loaded.default ?? loaded['module.exports'];
  if (isEntry(found)) return found;
  throw new ConfigError(`${file} must export what serveWorker() answers, as module.exports or its default export`);
};

const answerOn = (port, entryOf, onOver = noop) => {
  const link = new Link(port, { logger: globalThis.console });
  let host = null;
  link.serve = {
    __proto__: null,
    load: async (init) => {
      const entry = await entryOf(init);
      host = entry.host();
      return host.load(link, init);
    },
    ready: () => host.ready(),
    stop: (options) => host?.stop(options),
    peer: (given) => host.peer(given),
    check: (expected) => host.check(expected),
  };
  link.onClose = () => {
    host?.leave();
    onOver();
  };
  return link;
};

// The file's export is taken from there: serveWorker() listens to nobody.
const drive = () => {
  isDriven = true;
};

/** entry.js': waits for the link of this thread among what else its parent may post. */
const answerGroup = (parent) => {
  drive();
  listenTo(parent, ({ file }) => loadEntry(file));
};

const listenTo = (parent, entryOf) => {
  const onMessage = (message) => {
    if (message?.type !== THREAD_MESSAGE) return;
    parent.off('message', onMessage);
    answerOn(message.port, entryOf);
  };
  parent.on('message', onMessage);
};

const checkGiven = (given) => {
  if (typeof given === 'function') return;
  if (typeof given === 'object' && given !== null) {
    if (hasMethod(given.router, 'getProcedure') || hasMethod(given.rpc, 'attach')) return;
  }
  throw new ConfigError('serveWorker: give it { router }, { rpc } or a function that answers a server');
};

/**
 * Describes what a thread of a group serves: the options of an RpcServer, or
 * a function that is handed its host and answers either those or anything
 * with `listen()` and `close({ drain })`.
 */
const serveWorker = (given) => {
  checkGiven(given);
  const entry = new WorkerEntry(given);
  // A thread the application started itself (a group's `spawn`).
  if (!isMainThread && !isDriven) listenTo(parentPort, () => entry);
  return entry;
};

module.exports = { isEntry, loadEntry, answerOn, drive, answerGroup, serveWorker };
