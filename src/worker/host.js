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
const { isMainThread, parentPort } = require('node:worker_threads');

const { ConfigError } = require('../errors.js');
const { createLoggerWriter } = require('../logging.js');
const { Link, LINK_VERSION } = require('./link.js');

const ENTRY = Symbol.for('wrpc.workerEntry');
const THREAD_MESSAGE = 'wrpc:thread';
// What serveWorker() reads itself; the rest are options of the RpcServer.
const OWN_KEYS = new Set(['onStop']);

// Set in a thread that entry.js started: the file's export is taken from
// there, and serveWorker() has nobody to listen to by itself.
let isDriven = false;

const hasMethod = (value, name) => typeof value?.[name] === 'function';

class WorkerHost {
  #given;
  #log = createLoggerWriter(false);
  // What the factory answered — anything with listen() and close() — or null.
  #server = null;
  #onStop = null;
  /** The core that answers what is asked of this thread, or null. */
  rpc = null;
  group = '';
  slot = 0;

  constructor(given) {
    this.#given = given;
  }

  async load(link, init) {
    this.group = init.group;
    this.slot = init.slot;
    const given = this.#given;
    const built = typeof given === 'function' ? await given(this) : given;
    if (hasMethod(built, 'listen')) {
      this.#server = built;
      this.rpc = built.rpc ?? null;
    } else this.#serve(built);
    return { version: LINK_VERSION };
  }

  #serve(options) {
    if (typeof options !== 'object' || options === null) {
      throw new ConfigError('serveWorker: options, or something with listen() and close(), are required');
    }
    const { RpcServer, rpcOptions } = require('../rpc/core.js');
    const { onStop = null } = options;
    if (onStop !== null && typeof onStop !== 'function') {
      throw new ConfigError('serveWorker: onStop must be a function');
    }
    this.#onStop = onStop;
    this.rpc = new RpcServer(rpcOptions(options, OWN_KEYS, 'serveWorker: options'));
    this.#log = createLoggerWriter(options.logger ?? globalThis.console);
  }

  async ready() {
    if (this.#server !== null) await this.#server.listen();
  }

  async stop({ drain = 0 } = {}) {
    if (this.#server !== null) return void (await this.#server.close({ drain }));
    if (this.rpc !== null) await this.rpc.close();
    if (this.#onStop !== null) await this.#onStop();
  }

  get log() {
    return this.#log;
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

const answerOn = (port, entryOf) => {
  const link = new Link(port);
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
  };
  return link;
};

/** entry.js': waits for the link of this thread among what else its parent may post. */
const answerGroup = (parent) => {
  isDriven = true;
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
  if (typeof given !== 'object' || given === null || !hasMethod(given.router, 'getProcedure')) {
    throw new ConfigError('serveWorker: give it { router } or a function that answers a server');
  }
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

module.exports = { answerGroup, serveWorker };
