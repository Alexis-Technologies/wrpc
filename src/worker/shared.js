'use strict';

// What the servers in the threads of a process have in common: the sessions,
// the backplane their rooms span and, for an event stream whose POST came to
// another thread, who holds it. All of it is the thread's that created the
// groups — one owner, asked over the links (Shared) — and each thread has
// something shaped like the real thing to give its server (sharedOf).

const { ConfigError, ClosedError } = require('../errors.js');
const { createLoggerWriter } = require('../logging.js');
const { MemorySessionStore } = require('../rpc/sessions.js');
const { isBackplane, MemoryBackplane } = require('../scaling/index.js');
const { hasFunctions } = require('./port.js');
const { Moved } = require('./link.js');

// What a channel that carries a POST answers with.
const ANSWER = 1;

// The calls of a SessionStore a thread may make; the last two are optional.
const STORE_CALLS = new Set(['get', 'set', 'delete', 'touch', 'deleteBySubject']);

const noop = () => {};

// Bytes in a buffer of their own: the one behind a small body is a slab its
// neighbours are in, and all of it would go along.
const ownBody = (body) => (ArrayBuffer.isView(body) ? new Uint8Array(body) : body);

const bufferOf = (body) =>
  ArrayBuffer.isView(body) ? Buffer.from(body.buffer, body.byteOffset, body.byteLength) : body;

// The owner's end.
class Shared {
  store;
  backplane;
  // Which thread holds an event stream, by the id of its channel.
  #streams = new Map();
  #log;

  constructor({ sessions = null, backplane = null, logger }) {
    if (sessions !== null && !hasFunctions(sessions, ['get', 'set', 'delete'])) {
      throw new ConfigError('createWorkers: options.sessions must be a session store with get, set and delete');
    }
    if (backplane !== null && !isBackplane(backplane)) {
      throw new ConfigError('createWorkers: options.backplane does not implement the backplane contract');
    }
    this.#log = createLoggerWriter(logger);
    this.store = sessions ?? new MemorySessionStore({ logger });
    this.backplane = backplane ?? new MemoryBackplane({ logger });
  }

  /** What the store of a thread has to be told it may do. */
  get facts() {
    const { store } = this;
    return { touch: typeof store.touch === 'function', bySubject: typeof store.deleteBySubject === 'function' };
  }

  // Nobody in the thread waits for it, as nobody does for a broker's.
  async #publish(channel, message) {
    try {
      await this.backplane.publish(channel, message);
    } catch (error) {
      this.#log.error({ err: error, event: 'backplane.publish', channel });
    }
  }

  /** What a thread may ask of all this; `stop()` once it is gone. */
  serve(thread) {
    const channels = new Map(); // channel -> Promise<unsubscribe>
    const leave = (channel) => {
      const subscribed = channels.get(channel);
      channels.delete(channel);
      subscribed?.then((off) => off()).catch(noop);
    };
    const serve = {
      session: ({ call, args }) => {
        if (!STORE_CALLS.has(call)) throw new ConfigError(`A session store has no call '${call}'`);
        return this.store[call](args[0], args[1], args[2]);
      },
      publish: ({ channel, message }) => this.#publish(channel, message),
      subscribe: async (channel) => {
        const deliver = (message) => thread.link.notify('message', { channel, message });
        const subscribed = Promise.resolve(this.backplane.subscribe(channel, deliver));
        channels.set(channel, subscribed);
        try {
          await subscribed;
        } catch (error) {
          if (channels.get(channel) === subscribed) channels.delete(channel);
          throw error;
        }
      },
      unsubscribe: leave,
      'stream-opened': (id) => void this.#streams.set(id, thread),
      'stream-closed': (id) => {
        if (this.#streams.get(id) === thread) this.#streams.delete(id);
      },
      // The way to the thread that holds a stream, or null where none does.
      stream: (id) => {
        const holder = this.#streams.get(id);
        if (holder === undefined || holder === thread || holder.state === 'gone') return null;
        const way = holder.share(thread.key);
        return new Moved(way, way.port === null ? [] : [way.port]);
      },
    };
    const stop = () => {
      for (const channel of Array.from(channels.keys())) leave(channel);
      for (const stream of this.#streams) if (stream[1] === thread) this.#streams.delete(stream[0]);
    };
    return { serve, stop };
  }
}

// A thread's end: the store of its sessions.
const storeOf = (link, { touch, bySubject }) => {
  const call =
    (name) =>
    (...args) =>
      link.request('session', { call: name, args });
  const store = { get: call('get'), set: call('set'), delete: call('delete') };
  // Present only where the real one has them: that is how a server asks.
  if (touch) store.touch = call('touch');
  if (bySubject) store.deleteBySubject = call('deleteBySubject');
  return store;
};

// And its backplane: one subscription of the owner's for each channel, however
// many handlers it has here.
class ThreadBackplane {
  #link;
  #channels = new Map(); // channel -> { handlers, live }
  #isClosed = false;
  name = 'worker';

  constructor(link, host) {
    this.#link = link;
    link.serve.message = ({ channel, message }) => {
      const held = this.#channels.get(channel);
      if (held === undefined) return;
      // A copy: a handler may subscribe or leave as it is told.
      const handlers = Array.from(held.handlers);
      for (let i = 0; i < handlers.length; i++) {
        if (!held.handlers.has(handlers[i])) continue;
        try {
          handlers[i](message);
        } catch (error) {
          host.log.error({ err: error, event: 'backplane.handler', channel });
        }
      }
    };
  }

  publish(channel, message) {
    if (!this.#isClosed) this.#link.notify('publish', { channel, message });
  }

  async subscribe(channel, handler) {
    if (this.#isClosed) throw new ClosedError('The backplane is closed');
    let held = this.#channels.get(channel);
    if (held === undefined) {
      held = { handlers: new Set(), live: this.#link.request('subscribe', channel) };
      this.#channels.set(channel, held);
    }
    held.handlers.add(handler);
    try {
      await held.live;
    } catch (error) {
      if (this.#channels.get(channel) === held) this.#channels.delete(channel);
      throw error;
    }
    return () => {
      if (!held.handlers.delete(handler) || held.handlers.size > 0) return;
      if (this.#channels.get(channel) !== held) return;
      this.#channels.delete(channel);
      this.#link.notify('unsubscribe', channel);
    };
  }

  close() {
    if (this.#isClosed) return;
    this.#isClosed = true;
    for (const channel of this.#channels.keys()) this.#link.notify('unsubscribe', channel);
    this.#channels.clear();
  }
}

/**
 * What a server is given to serve event streams with others behind one port:
 * a stream lives in the thread its GET came to, and a POST for it may come to
 * any (`streamHost` of an RpcServer).
 */
class StreamHost {
  #link;
  #workers;

  constructor(link, workers) {
    this.#link = link;
    this.#workers = workers;
  }

  opened(id) {
    this.#link.notify('stream-opened', id);
  }

  closed(id) {
    this.#link.notify('stream-closed', id);
  }

  /** Has the thread that holds `id` answer `call`; false where none does. */
  async forward(id, call) {
    const way = await this.#link.request('stream', id);
    if (way === null) return false;
    const link = this.#workers.linkTo(way.key, way.port);
    const { method, url, headers, remoteAddress, encrypted, raw } = call;
    // A body its host parsed goes as it came, where the host kept that.
    const body = ownBody(typeof raw === 'string' || ArrayBuffer.isView(raw) ? raw : call.body);
    const posted = { method, url, headers: { ...headers }, remoteAddress, encrypted, body };
    const channel = link.open('post', posted, ArrayBuffer.isView(body) ? [body.buffer] : undefined);
    return new Promise((resolve) => {
      channel.onMessage = (_type, answer) => {
        call.respond({ ...answer, body: bufferOf(answer.body) });
        resolve(true);
      };
      channel.onClose = () => resolve(false);
      call.onAbort?.(() => channel.close());
    });
  }
}

/** The host's: a request for an event stream of this thread that came to another. */
const servePost = ({ rpc }, _link, channel, call) => {
  void rpc.handleHttpCall({
    ...call,
    body: bufferOf(call.body),
    respond: ({ status, headers, body }) => {
      channel.send(ANSWER, { status, headers, body: ownBody(body) });
      channel.close();
    },
    onAbort: (listener) => {
      channel.onClose = listener;
    },
  });
};

/** `host.shared`: the options of a server that is one of several in the process. */
const sharedOf = (link, { instanceId, store }, host) => ({
  instanceId,
  sessions: { store: storeOf(link, store) },
  backplane: new ThreadBackplane(link, host),
});

module.exports = { Shared, StreamHost, servePost, sharedOf };
