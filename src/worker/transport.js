'use strict';

// A client of an RpcServer that lives in another thread, both halves:
// `WrpcClient.transport.worker`, registered when @alexify/wrpc/worker is
// required (the sse/webrtc/broker idiom), and what answers it there.
//
//   const client = await connect('worker://cpu', {
//     transport: 'worker',
//     workers,                 // createWorkers(), or `host.workers` in a thread
//     mode: 'stateless',       // or 'session' (the default)
//   });
//
// 'session' is the whole protocol with one thread of the group, until that
// thread or the connection is over; the ordinary reconnect then finds
// another. 'stateless' is request/response, like the http transport: every
// frame goes to the least busy thread — no events, subscriptions or streams.
//
// Nobody is trusted for being in the process: the server restores a session
// from `headers`, as from any client's, unless the caller vouches for one
// with `session`.

const { WrpcClient, ClientTransport } = require('../client/core.js');
const { ServerTransport } = require('../rpc/server-transport.js');
const { ConfigError, ClosedError, statusIn } = require('../errors.js');
const { isWorkerPool, hasFunctions } = require('./port.js');

const DEFAULT_REQUEST_TIMEOUT = 30_000;
const META_HEADER = 'x-wrpc-meta';

// What a channel of either kind carries: the server's answer to its opening,
// and the frames of the protocol, texts and bytes.
const WELCOME = 1;
const FRAME = 2;

// worker://cpu → 'cpu'
const groupOf = (url) => {
  const match = /^worker:\/\/([^/?#]+)/.exec(`${url}`);
  if (match === null) throw new ConfigError(`worker transport: the url must be worker://<group>, got '${url}'`);
  return match[1];
};

const poolOf = (workers, group) => {
  if (isWorkerPool(workers)) return workers;
  if (hasFunctions(workers, ['pool'])) return workers.pool(group);
  throw new ConfigError('worker transport: options.workers must come from createWorkers(), or be host.workers');
};

// What the client says of itself as it connects: labels, and a credential
// where `headers` holds one.
const headersOf = ({ headers, meta }) => {
  const said = { ...headers };
  if (meta) said[META_HEADER] = JSON.stringify(meta);
  return said;
};

class ClientWorkerTransport extends ClientTransport {
  static kind = 'worker';

  mode = 'session';

  #pool = null;
  #headers = {};
  #requestTimeout = DEFAULT_REQUEST_TIMEOUT;
  #ticket = null;
  #channel = null;
  // Gives up on the open that asks for a thread, and on the requests under way.
  #controller = null;

  async open(options = {}) {
    if (this.active) return;
    const mode = options.mode ?? 'session';
    if (mode !== 'session' && mode !== 'stateless') {
      throw new ConfigError("worker transport: mode must be 'session' or 'stateless'");
    }
    const { session = null } = options;
    if (session !== null && (typeof session !== 'object' || Array.isArray(session))) {
      throw new ConfigError('worker transport: options.session must be an object');
    }
    if (session !== null && mode === 'stateless') {
      throw new ConfigError(
        "worker transport: options.session needs mode: 'session' — a request says who it is in headers",
      );
    }
    this.#pool = poolOf(options.workers, groupOf(this.url));
    this.#headers = headersOf(options);
    this.#requestTimeout = options.requestTimeout ?? DEFAULT_REQUEST_TIMEOUT;
    this.mode = mode;
    this.persistent = mode === 'session';
    this.revision = this.attachments !== false && !this.codec ? 2 : 1;
    this.#controller = new AbortController();
    if (mode === 'session') await this.#connect(options);
    this.active = true;
    this.emit('open');
  }

  async #connect({ session = null, meta = null }) {
    const { signal } = this.#controller;
    if (this.negotiated) this.codec = null;
    const reads = this.attachments !== false && !this.codec ? 2 : 1;
    const codecs = this.negotiated && reads === 2 ? this.negotiated.offers('port') : [];
    const ticket = await this.#pool.claim({ use: 'session', signal });
    let welcome = null;
    try {
      signal.throwIfAborted();
      const channel = ticket.link.open('session', { headers: this.#headers, meta, session, v: reads, codecs });
      this.#channel = channel;
      this.#ticket = ticket;
      welcome = await new Promise((resolve, reject) => {
        channel.onMessage = (type, payload) => {
          // Behind the welcome everything is the client's, in order: what an
          // onConnect hook sent is there before the first call is answered.
          channel.onMessage = (_type, data) => void this.emit('message', data);
          if (type === WELCOME) resolve(payload);
        };
        channel.onClose = (error) => reject(error ?? new ClosedError('Connection closed'));
      });
    } catch (error) {
      ticket.release();
      this.#channel = null;
      this.#ticket = null;
      throw error;
    }
    this.revision = welcome.v === 2 && reads === 2 ? 2 : 1;
    if (typeof welcome.codec === 'string' && this.negotiated?.speaks(welcome.codec)) {
      this.codec = this.negotiated.open(welcome.codec);
    }
    this.#channel.onDrain = () => void this.emit('drain');
    this.#channel.onClose = (error) => this.#lost(error);
  }

  #lost(error) {
    this.#ticket?.release();
    this.#ticket = null;
    this.#channel = null;
    if (!this.active) return;
    this.active = false;
    this.emit('close', error);
  }

  // A call taken back — cancelled, or past its timeout — may be one no signal
  // reaches: the group finds out whether its thread still answers.
  send(packet) {
    super.send(packet);
    if (packet.type === 'cancel') this.#ticket?.overdue();
  }

  write(data) {
    if (!this.active) throw new ClosedError('Not connected');
    if (this.mode === 'stateless') {
      void this.#request(data, this.#controller.signal);
      return true;
    }
    return this.#channel.write(FRAME, data);
  }

  // One frame, answered once, by whichever thread is the least busy.
  async #request(data, signal) {
    let ticket = null;
    let timer = null;
    try {
      ticket = await this.#pool.claim({ use: 'call', signal });
      signal.throwIfAborted();
      const codec = this.codec?.contentType ?? null;
      const channel = ticket.link.open('request', { headers: this.#headers, codec, body: data });
      const answer = await new Promise((resolve, reject) => {
        const giveUp = () => {
          ticket.overdue();
          channel.close();
          reject(new ClosedError('The request was given up on'));
        };
        timer = setTimeout(giveUp, this.#requestTimeout);
        signal.addEventListener('abort', giveUp, { once: true });
        channel.onMessage = (_type, payload) => {
          signal.removeEventListener('abort', giveUp);
          resolve(payload);
        };
        channel.onClose = (error) => reject(error ?? new ClosedError('The request was not answered'));
      });
      this.emit('message', answer);
    } catch (error) {
      // Closed under it: the client has settled its calls itself.
      if (!signal.aborted) this.failPackets(data, statusIn(error) ?? 503);
    } finally {
      clearTimeout(timer);
      ticket?.release();
    }
  }

  close() {
    this.#controller?.abort(new ClosedError('Connection closed'));
    this.#channel?.close();
    this.#lost(null);
  }
}

// The server's side of a session: a persistent transport of its RpcServer.
class WorkerSessionTransport extends ServerTransport {
  kind = 'worker';
  #channel;

  constructor(channel) {
    super('worker');
    this.#channel = channel;
    // What makes its client a persistent one (Client.persistent).
    this.connection = this;
    channel.onMessage = (_type, data) => void this.emit(typeof data === 'string' ? 'packet' : 'chunk', data);
    channel.onDrain = () => void this.emit('drain');
    channel.onClose = () => void this.emit('close');
  }

  write(data) {
    return this.#channel.write(FRAME, data);
  }

  close() {
    this.#channel.close();
  }
}

/** The host's: a client of another thread connects to its core. */
const serveSession = ({ rpc }, _link, channel, { headers, meta, session, v, codecs }) => {
  const transport = new WorkerSessionTransport(channel);
  const revision = rpc.revision === 2 && v === 2 ? 2 : 1;
  if (revision === 1) transport.setRevision(1);
  const token = revision === 2 && codecs.length > 0 ? rpc.selectCodec(codecs, 'port') : null;
  channel.write(WELCOME, { v: rpc.revision, codec: token });
  if (token !== null) transport.codec = rpc.openCodec(token, 'port');
  // Inside one process there is nobody to keep the frames from.
  const options = { encrypted: true };
  if (session === null) options.request = { headers, url: '', remoteAddress: 'worker' };
  else {
    options.session = { data: session, state: session };
    options.meta = { headers, data: meta ?? {}, remoteAddress: 'worker' };
  }
  rpc.attach(transport, options);
};

/** The host's: one request of another thread, answered once. */
const serveRequest = ({ rpc }, _link, channel, { headers, codec, body }) => {
  const isText = typeof body === 'string';
  const type = codec ?? (isText ? 'application/json' : 'application/octet-stream');
  void rpc.handleHttpCall({
    method: 'POST',
    url: rpc.basePath || '/',
    // `Accept` as every wRPC client says it: this one reads framed messages.
    headers: { ...headers, 'content-type': type, accept: 'application/json, application/octet-stream' },
    body: isText ? body : Buffer.from(body.buffer, body.byteOffset, body.byteLength),
    remoteAddress: 'worker',
    encrypted: true,
    respond: ({ headers: said, body: answer }) => {
      const isFrame = `${said['Content-Type']}`.startsWith('application/octet-stream');
      channel.write(FRAME, isFrame ? answer : `${answer}`);
      channel.close();
    },
    onAbort: (listener) => {
      channel.onClose = listener;
    },
  });
};

// Assigned INTO the registry, never replacing it (see src/client/core.js).
WrpcClient.transport.worker = ClientWorkerTransport;

module.exports = { ClientWorkerTransport, serveSession, serveRequest };
