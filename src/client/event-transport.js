'use strict';

// A page's transport to the worker that holds its connection (WrpcClientProxy
// in ./proxy.js) — or to a server its port was attached to (attachPort). Part
// of @alexify/wrpc/worker, not of the main entry: only a page behind a worker
// pays for it.
//
// Browser-budgeted.

const { ClientTransport } = require('./core.js');
const { decodeQuietly } = require('./transports.js');
const { jsonParse, WRITE_HIGH_WATER_MARK } = require('../utils.js');
const { ConfigError, ClosedError } = require('../errors.js');

// The ping a worker's port paces itself by (ClientEventTransport.write): a
// port takes whatever it is posted, like a WebSocket, and has not even a
// `bufferedAmount` to ask — so its far end is asked instead, and the pong
// is the 'drain'. `pace` tells it from a heartbeat, for a worker that holds
// the answer back while its own socket is full — and the answer says `pace`
// too, so that the pong of a heartbeat asked meanwhile is not taken for it.
// An end older than that answers it at once, like any ping, with a pong
// like any other.
const PACE_PING = { type: 'ping', pace: true };
const PACE_PING_TEXT = JSON.stringify(PACE_PING);

const isPongText = (data) => typeof data === 'string' && data.startsWith('{"type":"pong"');

// The worker to dial in place of `worker`: itself, unless it is a
// ServiceWorker that was replaced. Such a one is `redundant` for good and
// what is posted to it goes nowhere — a page that held on to it dialled it
// again at every heartbeat it missed, and "opened", since a port cannot fail
// to. The worker that took over is the page's controller: taken only when it
// is another one and alive, because a browser calls the old worker redundant
// before it has moved the page to the new one — until then there is nobody
// to dial, and the open says so (the reconnect cycle asks again).
const successorOf = (worker) => {
  if (!worker || worker.state !== 'redundant') return worker;
  const controller = globalThis.navigator?.serviceWorker?.controller;
  return controller && controller !== worker && controller.state !== 'redundant' ? controller : null;
};

// The answer to the first ping, or null for a message that is none.
const readPong = (codec, data) => {
  if (codec) return decodeQuietly(codec, data);
  return isPongText(data) ? jsonParse(data) : null;
};

class ClientEventTransport extends ClientTransport {
  static kind = 'event';

  // A port has no handshake, so the revision rides the first ping and its
  // pong (protocol.md#versioning): until the other end — the worker proxy,
  // or a server the port is attached to — said it reads framed messages,
  // this side sends none. A 1.0 worker answers a plain pong.
  revision = 1;
  // And until that pong said `pace`: what is behind a port may be a worker
  // of an older release, which routes a stream's limit to no page at all
  // (2.0.1 hands one that crossed the stream's end to every page, each of
  // which had never heard of the stream).
  pacing = false;
  // A port says nothing when its far end is gone — a worker that was
  // terminated or crashed, a ServiceWorker its browser stopped: a call
  // waited out its timeout, and a writer held by write() waited for a pong
  // that never came, for good. The client's heartbeat is the one thing that
  // notices; a worker answers its ping itself (WrpcClientProxy), at once.
  heartbeat = true;

  #port = null;
  // What `worker` was given as, kept as given — a function is asked again
  // on every open — and what this open dialled: the worker, or the port of
  // a SharedWorker.
  #source = null;
  #worker = null;
  // The ServiceWorker this open dialled, listened to for its end
  // (#watch), and the listener.
  #watched = null;
  #onState = null;
  // Counts the opens that asked a function and every close: the answer of
  // one that was given up meanwhile is nobody's (open).
  #attempt = 0;
  // Set by a pong that names a revision at all: a 2.x end, which also
  // understands the goodbye a 1.0 proxy would throw on.
  #modern = false;
  // The pacing of write(): what was posted since the far end last answered,
  // whether it was asked again, and whether it answers at all — nothing is
  // paced before the first pong, by an end that may answer none (a server
  // under a codec of bytes reads a ping as a chunk).
  #posted = 0;
  #asked = false;
  #answers = false;

  async open(options = {}) {
    if (this.active) return;
    const source = options.worker ?? this.#source;
    if (!source) throw new ConfigError('Worker not provided');
    this.#source = source;
    // A function is asked for the worker on EVERY open, like the channel of
    // a WebRTC transport: the worker of the last open may be gone — a
    // ServiceWorker is replaced under a page that stays. The answer of an
    // open that was given up meanwhile (the connect deadline terminates the
    // transport) opens nothing: it used to post a connect on top of the
    // attempt that followed. A worker handed over as it is takes no turn of
    // the loop to dial.
    let worker = source;
    if (typeof source === 'function') {
      const attempt = ++this.#attempt;
      worker = await source();
      if (attempt !== this.#attempt) throw new ClosedError('Connection terminated');
    }
    worker = successorOf(worker);
    // Nobody to dial yet: not a mistake in a program, and asked again.
    if (!worker) throw new ClosedError('Worker not available');
    // A SharedWorker is reached through its `port`; a ServiceWorker, a
    // dedicated Worker or a raw MessagePort posts directly. Resolved for
    // this open: online() and offline() address what it dialled.
    this.#worker = worker.port ?? worker;
    this.#watch(worker);
    const { port1, port2 } = new MessageChannel();
    this.#port = port1;
    this.revision = 1;
    this.pacing = false;
    this.#modern = false;
    this.#posted = 0;
    this.#asked = false;
    this.#answers = false;
    // A negotiated codec is this port's to agree on: the last one's is gone.
    if (this.negotiated) this.codec = null;
    // What this side reads: 2, or 1 under `attachments: false` / a codec.
    const { codec } = this;
    const mine = this.attachments !== false && !codec ? 2 : 1;
    let negotiating = true;
    port1.addEventListener('message', ({ data }) => {
      if (data === undefined) return;
      // Only until the first pong: it answers the ping below, and is the
      // transport's — the core never asked for it. Under a packet codec it
      // is the codec's, like everything the other end writes.
      if (negotiating) {
        const pong = readPong(codec, data);
        if (pong?.type === 'pong') {
          negotiating = false;
          this.#modern = pong.v !== undefined;
          this.revision = pong.v === 2 && mine === 2 ? 2 : 1;
          this.pacing = pong.pace === true;
          // The codec the far end picked from this ping's offer: every packet
          // after this pong, both ways (protocol.md#packet-codecs).
          if (this.negotiated && typeof pong.codec === 'string' && this.negotiated.speaks(pong.codec)) {
            this.codec = this.negotiated.open(pong.codec);
          }
          this.#answers = true;
          return;
        }
      }
      // The answer to this transport's own ping (write): what was posted
      // before it has been taken, and its writers may go on. It says `pace`
      // where the far end carries limits (`pacing`) — any other pong then
      // is the client's, the answer to its heartbeat. An end that never
      // said `pace` answers every ping at once and alike: any pong does.
      // Written in the codec of the port as it is NOW: one agreed on by the
      // first pong was not there when the port opened, and a writer waited
      // for good for a pong looked for in JSON.
      if (this.#asked) {
        const pong = readPong(this.codec, data);
        if (pong?.type === 'pong' && (pong.pace === true || !this.pacing)) {
          this.#asked = false;
          this.#posted = 0;
          return void this.emit('drain');
        }
      }
      this.emit('message', data);
    });
    // The worker closed this port — its proxy was closed, or let the page go:
    // the page dials again at once, where its engine says so, and not at the
    // heartbeat it misses. Only of the port in use: a close of the one before
    // it comes late.
    port1.addEventListener('close', () => {
      if (this.#port === port1) this.terminate();
    });
    port1.start();
    // Declared headers travel in the connect message for the port's
    // consumer. The built-in proxy (client/proxy.js) ignores them — its own
    // WrpcClient carries its own options — but a custom consumer that
    // attaches ports to an RpcServer can hand them to attachPort.
    const connect = { type: 'wrpc:connect' };
    if (options.headers) connect.headers = options.headers;
    if (options.meta) connect.meta = options.meta;
    this.#worker.postMessage(connect, [port2]);
    // First on the port, before anything the core sends: by the time a
    // `load()` is answered the revision is known. Not waited for — a call
    // sent before the pong leaves as revision 1, which every end reads. A
    // server under a packet codec decodes every message with it: a JSON
    // ping was a malformed packet there, answered with an id-less 500.
    const ping = { type: 'ping', v: mine };
    // A negotiated codec's tokens ride the same ping; the pong names the one
    // the far end picked, and every packet after it is in that codec.
    if (this.negotiated && mine === 2) {
      const tokens = this.negotiated.offers('port');
      if (tokens.length > 0) ping.codec = tokens;
    }
    port1.postMessage(codec ? codec.encode(ping) : JSON.stringify(ping));
    this.active = true;
    this.emit('open');
  }

  // A ServiceWorker says when it is over: `redundant`, once another took
  // its place or it was unregistered. Waiting for a heartbeat to miss it was
  // forty seconds of calls into a port nobody reads — so the port is closed
  // at once, and the open that follows dials the worker that took over
  // (successorOf). Only a ServiceWorker has a `state`: a dedicated Worker, a
  // SharedWorker and a MessagePort are left alone.
  #watch(worker) {
    this.#unwatch();
    if (worker.state === undefined || typeof worker.addEventListener !== 'function') return;
    const onState = () => {
      if (worker.state === 'redundant') this.terminate();
    };
    worker.addEventListener('statechange', onState);
    this.#watched = worker;
    this.#onState = onState;
  }

  #unwatch() {
    if (this.#watched === null) return;
    this.#watched.removeEventListener?.('statechange', this.#onState);
    this.#watched = null;
    this.#onState = null;
  }

  close() {
    // Whatever open is asking a function for its worker is given up.
    this.#attempt++;
    // A second close (terminate() after close(), or #openOrClose cleaning up
    // an open() that threw before a port existed) has nothing to close —
    // and must not replace the original error with a TypeError.
    if (!this.active) return;
    this.active = false;
    this.#unwatch();
    // A goodbye first: the worker releases what this page was waiting for
    // on it, where a MessagePort's own close event may never fire. Only to
    // an end that named a revision: a 1.0 proxy reads every message as a
    // packet and throws on this one.
    try {
      if (this.#modern) this.#port.postMessage({ type: 'wrpc:close' });
    } catch {
      // Already closed.
    }
    this.#port.close();
    this.#port = null;
    this.#asked = false;
    this.emit('close');
  }

  online() {
    this.#tell('wrpc:online');
  }

  offline() {
    this.#tell('wrpc:offline');
  }

  // To the worker the last open dialled. One that is gone may throw — and
  // WrpcClient.online() tells every connection in one loop, the ones behind
  // this one included: the open that follows finds another worker.
  #tell(type) {
    try {
      this.#worker?.postMessage({ type });
    } catch {
      // Nobody to tell.
    }
  }

  // Reports whether the far end has taken what was posted: false once more
  // than a megabyte went since it last answered — wait for 'drain', which is
  // its pong. No timer in it, so a hidden tab is paced like one in front;
  // and it is what stops a writer that never yields (writeAll() over one
  // buffer), which a message telling it to wait could not reach.
  write(data) {
    if (!this.#port) throw new ClosedError('Not connected');
    this.#port.postMessage(data);
    if (!this.#answers) return true;
    this.#posted += data.length ?? data.byteLength ?? 0;
    if (this.#posted <= WRITE_HIGH_WATER_MARK) return true;
    if (!this.#asked) {
      this.#asked = true;
      this.#port.postMessage(this.codec ? this.codec.encode(PACE_PING) : PACE_PING_TEXT);
    }
    return false;
  }
}

module.exports = { ClientEventTransport };
