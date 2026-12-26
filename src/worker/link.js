'use strict';

// One MessagePort between two threads, shared by everything they say to each
// other: channels (a call, a subscription, a connection), requests and
// notices, pings. Both ends are alike; `isOwner` only splits the channel ids.
//
// One port and not one per channel, and one message per turn of the loop and
// not one per frame: 7.0 M frames a second went both ways in messages of 64
// against 0.83 M one by one, and 0.56 M over a port each — which costs 22 KiB
// of memory besides (bench/worker-link.js). A turn that says more than FLUSH_*
// posts several messages, so that the other thread's loop is not held by one.
//
// A value of the application's — a call's arguments, a result — may be
// something structured clone refuses. It is posted by itself, at once, so
// that the refusal is thrown to whoever sent it; in a batch it would take the
// frames of everybody else with it.

const { receiveMessageOnPort } = require('node:worker_threads');

const { createLoggerWriter } = require('../logging.js');
const { ClosedError, ProtocolError } = require('../errors.js');
const { describeError, restoreError } = require('./errors.js');
const { plainOf } = require('./values.js');

// What the two ends of a port have to agree on. They live in one process, but
// a dependency may bring another copy of this package into it.
const LINK_VERSION = 1;

const OPEN = 1;
const DATA = 2;
const CLOSE = 3;
const ACK = 4;
const REQUEST = 5;
const RESPONSE = 6;
const FAILURE = 7;
const NOTICE = 8;
const PING = 9;
const PONG = 10;

// A message is a flat list of frames, five slots each: the operation, the
// id, the type (or the name), the payload and its weight.
const STRIDE = 5;
const FLUSH_FRAMES = 512;
const FLUSH_BYTES = 256 * 1024;

// Flow control of one channel, in the weight of what was posted and is not
// answered for: `send` and `write` answer false above the first, 'drain'
// follows at the second, and the receiver answers in portions of the third.
const HIGH_WATER_MARK = 1024 * 1024;
const LOW_WATER_MARK = 256 * 1024;
const ACK_AT = 128 * 1024;
// A value whose size nobody measured (a feed's, a result) counts as this
// much: sixteen of them on their way are a window.
const VALUE_WEIGHT = 64 * 1024;
// What a frame costs besides its bytes.
const FRAME_WEIGHT = 64;

const noop = () => {};

// What a handler of a request answers when something in the value is to be
// moved and not copied: a port, a buffer.
class Moved {
  constructor(value, transfer) {
    this.value = value;
    this.transfer = transfer;
  }
}

// The bytes alone, in a buffer of their own. Cloning a view clones the WHOLE
// buffer behind it: ten bytes of a socket's read took 64 KiB along, the other
// connections' data in it.
const ownBytes = (bytes) => new Uint8Array(bytes);

class Channel {
  #link;
  #unanswered = 0;
  #owed = 0;
  #isBlocked = false;
  #isPaused = false;
  closed = false;
  // Set by whoever opened the channel, or by the link's `onOpen`:
  // onMessage(type, payload), onDrain(), onClose(error | null).
  onMessage = noop;
  onDrain = noop;
  onClose = noop;

  constructor(link, id, kind) {
    this.#link = link;
    this.id = id;
    this.kind = kind;
  }

  /** What was sent and is not answered for yet. */
  get bufferedAmount() {
    return this.#unanswered;
  }

  /** A value of the application's. Throws a DataCloneError; answers false above the high-water mark. */
  send(type, value, transfer = undefined) {
    if (this.closed) return false;
    this.#link.postValue(DATA, this.id, type, value, VALUE_WEIGHT, transfer);
    return this.#count(VALUE_WEIGHT);
  }

  /** A text, bytes — which are copied — or a small record of wRPC's own. Answers false above the high-water mark. */
  write(type, data) {
    if (this.closed) return false;
    const weight = (data.length ?? 0) + FRAME_WEIGHT;
    this.#link.post(DATA, this.id, type, data, weight);
    return this.#count(weight);
  }

  /** The other end is answered no more: past a window it stops sending. */
  pause() {
    this.#isPaused = true;
  }

  resume() {
    this.#isPaused = false;
    this.#answer();
  }

  /** Ends the channel at both ends; `error` is what the other one is told. */
  close(error = null) {
    if (this.closed) return;
    this.#link.post(CLOSE, this.id, 0, error === null ? null : describeError(error), 0);
    this.finish(null);
  }

  #count(weight) {
    this.#unanswered += weight;
    if (this.#unanswered <= HIGH_WATER_MARK) return true;
    this.#isBlocked = true;
    return false;
  }

  #answer() {
    if (this.#isPaused || this.closed || this.#owed < ACK_AT) return;
    this.#link.post(ACK, this.id, 0, this.#owed, 0);
    this.#owed = 0;
  }

  /** The link's: a frame of the other end's. */
  receive(type, payload, weight) {
    this.onMessage(type, payload);
    this.#owed += weight;
    this.#answer();
  }

  /** The link's: the other end took `weight` of what was sent. */
  answered(weight) {
    this.#unanswered -= weight;
    if (!this.#isBlocked || this.#unanswered > LOW_WATER_MARK) return;
    this.#isBlocked = false;
    this.onDrain();
  }

  /** The link's: the channel is over, `error` when it was not this end's word. */
  finish(error) {
    if (this.closed) return;
    this.closed = true;
    this.#link.forget(this.id);
    this.onClose(error);
  }
}

class Link {
  #port;
  /** Where a listener that threw is said: set again by whoever learns of a logger later. */
  log = null;
  #channels = new Map();
  #requests = new Map();
  #pings = new Map();
  // The other end's ids are of the other parity.
  #nextChannel;
  #sequence = 0;
  #queue = [];
  #moved = [];
  #weight = 0;
  #isScheduled = false;
  #flush = () => {
    this.#isScheduled = false;
    this.flush();
  };
  closed = false;
  // What it was closed for: the word on whatever is asked of it after that.
  #failure = null;
  // Set in a thread that is there for one call and stands still after it
  // (piscina/thread.js): what would outlive the call is refused.
  isBrief = false;
  /** Asked for every channel the other end opens: `(channel, payload)`. */
  onOpen = null;
  /** Told once, when the port or the thread behind it is gone. */
  onClose = noop;
  /** The port closed under the link; what that means is the owner's to say. */
  onGone = () => this.fail(new ClosedError('The thread is gone'));
  /** Told whenever the last channel of the link is over. */
  onIdle = noop;
  /** What the other end may ask and tell, by name: `(payload) => answer`. */
  serve = { __proto__: null };

  constructor(port, { isOwner = false, logger = false } = {}) {
    this.#port = port;
    this.log = createLoggerWriter(logger);
    this.#nextChannel = isOwner ? 1 : 2;
    port.on('message', (batch) => this.#receive(batch));
    port.on('messageerror', (error) =>
      this.fail(new ClosedError('A message between threads is lost', { cause: error })),
    );
    port.on('close', () => this.onGone());
  }

  /** Opens a channel. `payload` is the application's: a DataCloneError is thrown here. */
  open(kind, payload, transfer = undefined) {
    if (this.closed) throw this.#failure;
    const id = this.#nextChannel;
    this.#nextChannel += 2;
    this.postValue(OPEN, id, kind, payload, 0, transfer);
    const channel = new Channel(this, id, kind);
    this.#channels.set(id, channel);
    return channel;
  }

  /** Asks the other end; `timeout` in ms, 0 for none. */
  request(name, payload = null, { timeout = 0, transfer = undefined } = {}) {
    if (this.closed) return Promise.reject(this.#failure);
    const id = ++this.#sequence;
    return new Promise((resolve, reject) => {
      const asked = { resolve, reject, timer: null };
      this.postValue(REQUEST, id, name, payload, 0, transfer);
      if (timeout > 0) {
        asked.timer = setTimeout(() => {
          this.#requests.delete(id);
          reject(new ClosedError(`The other thread did not answer '${name}' in ${timeout} ms`));
        }, timeout);
      }
      this.#requests.set(id, asked);
    });
  }

  /** Tells the other end; nobody answers. `payload` is wRPC's own. */
  notify(name, payload = null, transfer = undefined) {
    if (this.closed) return;
    if (transfer !== undefined) return void this.postValue(NOTICE, 0, name, payload, 0, transfer);
    this.post(NOTICE, 0, name, payload, 0);
  }

  /** Whether the other thread's loop turns: true once it answered, false after `timeout` ms without. */
  ping(timeout) {
    if (this.closed) return Promise.resolve(false);
    const id = ++this.#sequence;
    return new Promise((resolve) => {
      // A loop that was held up runs its timers before it reads what came
      // meanwhile: the pong may be in, and is looked for before it is missed.
      const giveUp = () => {
        if (this.#pings.delete(id)) resolve(false);
      };
      const timer = setTimeout(() => setImmediate(() => setImmediate(giveUp)), timeout);
      timer.unref();
      this.#pings.set(id, { resolve, timer });
      this.post(PING, id, 0, null, 0);
    });
  }

  /** A frame of wRPC's own: a text, bytes, a number, a described error. */
  post(operation, id, type, payload, weight) {
    if (this.closed) return;
    let data = payload;
    if (ArrayBuffer.isView(payload)) {
      data = ownBytes(payload);
      this.#moved.push(data.buffer);
    }
    this.#queue.push(operation, id, type, data, weight);
    this.#weight += weight;
    if (this.#weight >= FLUSH_BYTES || this.#queue.length >= FLUSH_FRAMES * STRIDE) return void this.flush();
    if (this.#isScheduled) return;
    this.#isScheduled = true;
    process.nextTick(this.#flush);
  }

  /**
   * A frame with a value of the application's: by itself, behind what was said
   * before it. One with a proxy in it — the state of a session — goes as the
   * plain copy; looked for only once the clone was refused, which moved nothing.
   */
  postValue(operation, id, type, value, weight, transfer = undefined) {
    if (this.closed) return;
    this.flush();
    try {
      this.#port.postMessage([operation, id, type, value, weight], transfer);
    } catch (error) {
      const plain = error.name === 'DataCloneError' ? plainOf(value) : value;
      if (plain === value) throw error;
      this.#port.postMessage([operation, id, type, plain, weight], transfer);
    }
  }

  /** Posts what waits for the end of the turn. */
  flush() {
    if (this.#queue.length === 0 || this.closed) return;
    const batch = this.#queue;
    const moved = this.#moved;
    this.#queue = [];
    this.#moved = [];
    this.#weight = 0;
    try {
      this.#port.postMessage(batch, moved);
    } catch (error) {
      this.#postEach(batch, error);
    }
  }

  // A batch with something in it that cannot be cloned, which nothing of
  // wRPC's own should have: only what it belongs to is to suffer for it.
  // Thrown from here it would be nobody's to catch, and the end of the thread.
  #postEach(batch, refused) {
    this.log.error({ err: refused, event: 'link.frame' });
    const failed = [];
    for (let i = 0; i < batch.length; i += STRIDE) {
      const frame = batch.slice(i, i + STRIDE);
      const moved = ArrayBuffer.isView(frame[3]) ? [frame[3].buffer] : undefined;
      try {
        this.#port.postMessage(frame, moved);
      } catch {
        // Said above; the channel it was for is over, and its two ends hear it.
        if (frame[0] === DATA || frame[0] === CLOSE) failed.push(frame[1]);
      }
    }
    const error = new ProtocolError('What was sent between threads cannot be cloned', { cause: refused });
    for (let i = 0; i < failed.length; i++) this.#channels.get(failed[i])?.close(error);
  }

  /**
   * Takes what the port holds already, in front of what is learnt another
   * way: a thread's last words are in it before anybody can know it is gone.
   */
  drain() {
    while (!this.closed) {
      const held = receiveMessageOnPort(this.#port);
      if (held === undefined) return;
      this.#receive(held.message);
    }
  }

  #receive(batch) {
    if (!Array.isArray(batch)) return;
    for (let i = 0; i < batch.length && !this.closed; i += STRIDE) {
      try {
        this.#take(batch[i], batch[i + 1], batch[i + 2], batch[i + 3], batch[i + 4]);
      } catch (error) {
        // A listener that threw is its own: the frames behind it are others'.
        this.log.error({ err: error, event: 'link.listener' });
      }
    }
  }

  #take(operation, id, type, payload, weight) {
    switch (operation) {
      case DATA:
        return void this.#channels.get(id)?.receive(type, payload, weight);
      case ACK:
        return void this.#channels.get(id)?.answered(payload);
      case OPEN:
        return this.#opened(id, type, payload);
      case CLOSE:
        return void this.#channels.get(id)?.finish(payload === null ? null : restoreError(payload));
      case REQUEST:
        return void this.#answer(id, type, payload);
      case RESPONSE:
      case FAILURE:
        return this.#settle(id, operation === RESPONSE, payload);
      case NOTICE:
        return void this.serve[type]?.(payload);
      case PING:
        return this.post(PONG, id, 0, null, 0);
      case PONG:
        return this.#ponged(id);
      default:
        throw new ProtocolError(`Unknown operation between threads: ${operation}`);
    }
  }

  #opened(id, kind, payload) {
    const channel = new Channel(this, id, kind);
    this.#channels.set(id, channel);
    if (this.onOpen === null) return channel.close(new ProtocolError(`Nobody serves '${kind}' in this thread`));
    this.onOpen(channel, payload);
  }

  async #answer(id, name, payload) {
    try {
      const handler = this.serve[name];
      if (handler === undefined) throw new ProtocolError(`Unknown request between threads: ${name}`);
      const answer = await handler(payload);
      const isMoved = answer instanceof Moved;
      const value = isMoved ? answer.value : answer;
      this.postValue(RESPONSE, id, 0, value, 0, isMoved ? answer.transfer : undefined);
    } catch (error) {
      this.post(FAILURE, id, 0, describeError(error), 0);
    }
  }

  #settle(id, isAnswer, payload) {
    const asked = this.#requests.get(id);
    if (asked === undefined) return;
    this.#requests.delete(id);
    clearTimeout(asked.timer);
    if (isAnswer) asked.resolve(payload);
    else asked.reject(restoreError(payload));
  }

  #ponged(id) {
    const asked = this.#pings.get(id);
    if (asked === undefined) return;
    this.#pings.delete(id);
    clearTimeout(asked.timer);
    asked.resolve(true);
  }

  /** A channel's: it is over. */
  forget(id) {
    if (this.#channels.delete(id) && this.#channels.size === 0) this.onIdle();
  }

  /** Says goodbye: what was posted before it still arrives. */
  close() {
    if (this.closed) return;
    this.flush();
    this.fail(new ClosedError('The link between the threads was closed'));
  }

  /** The other end is gone, or is given up on: everything that waits for it is told `error`. */
  fail(error) {
    if (this.closed) return;
    this.closed = true;
    this.#failure = error;
    this.#queue = [];
    this.#moved = [];
    this.#port.close();
    for (const asked of this.#pings.values()) {
      clearTimeout(asked.timer);
      asked.resolve(false);
    }
    this.#pings.clear();
    for (const asked of this.#requests.values()) {
      clearTimeout(asked.timer);
      asked.reject(error);
    }
    this.#requests.clear();
    // A snapshot: a channel's listener may close another one.
    const channels = Array.from(this.#channels.values());
    for (let i = 0; i < channels.length; i++) this.#end(channels[i], error);
    this.onClose(error);
  }

  #end(channel, error) {
    try {
      channel.finish(error);
    } catch (thrown) {
      this.log.error({ err: thrown, event: 'link.listener' });
    }
  }
}

module.exports = { LINK_VERSION, HIGH_WATER_MARK, LOW_WATER_MARK, VALUE_WEIGHT, Moved, Channel, Link };
