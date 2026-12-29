'use strict';

// The worker-side proxy (Service Worker, SharedWorker or dedicated Worker):
// forwards packets between a page's WrpcClient and a worker-held
// connection — one it dials itself (`url`), or the one of a WrpcClient the
// worker's own code uses as well (`client`), which it stands on through the
// client's RELAY method and nothing else.

const { Emitter, jsonParse } = require('../utils.js');
const {
  WrpcClient,
  CALL_TIMEOUT,
  RELAY,
  DIALLING,
  OPEN,
  hasTelemetry,
  normalizeReconnect,
  noResponder,
  viewOf,
} = require('./core.js');
const { Holds } = require('./holds.js');
const { PAGES } = require('./pages.js');
const { isAttachmentsFrame, decodeAttachments, hasBytes, encodeAttachments } = require('../attachments.js');
const { chunkDecode } = require('../chunks.js');
const { MAX_STREAMS, isLimit, shown } = require('../streams.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { ConfigError, ArgumentError, WrpcError, ClosedError, ProtocolError, statusIn } = require('../errors.js');

// How long the page whose limit holds a server stream back may say nothing
// before the pages beside it stop waiting for it (#least), and how often the
// worker looks (#watchLimits). A reader that is taking chunks says its limit
// every ten seconds (PACE_REPEAT in streams.js): three of those missed is a
// page that is not there — and it is well inside the two sweeps a sender
// gives a receiver that went silent, which a minute was not.
const LIMIT_AGE = 30_000;
const LIMIT_TICK = 10_000;

// How many of the server's asks a worker remembers the pages of (#asks): one
// a frozen page never answers stays until the connection closes.
const MAX_ASKS = 1024;

// The answer to a page's pacing ping (#ack): it says `pace`, as the ping
// did. A page's heartbeat is answered at once with a pong that does not —
// and one of those arriving while this one is held back for a full socket
// was taken for it: the page's writers went on, and its heartbeat, robbed
// of its pong, closed a port that was alive.
const PACE_PONG = '{"type":"pong","pace":true}';

const CLOSED = 'The worker closed its proxy';
// What a page is told of everything it was waiting for on a connection that
// is gone.
const LOST = Object.freeze({ message: 'The worker lost its connection to the server', code: 503 });

// The options of a proxy that is handed its connection: the rest are the
// connection's, and the client has them already.
const SHARED_KEYS = new Set(['client', 'router', 'logger']);

const checkShared = (options) => {
  for (const key of Object.keys(options)) {
    if (options[key] === undefined || SHARED_KEYS.has(key)) continue;
    const instead = 'pass it to WrpcClient.start() or connect()';
    throw new ConfigError(`WrpcClientProxy: options.${key} belongs to the client: ${instead}`);
  }
};

// The clients that stand behind a proxy: a second one would take the pages'
// answers of the first for its own.
const TAKEN = new WeakSet();

// How long a page that asks what units there are waits for the server's word
// on ones this worker has itself: a server that cannot be reached must not
// hold up what runs without it.
const INTROSPECT_WAIT = 1000;
const INTROSPECT = 'system/introspect';

const late = (ms) =>
  new Promise((resolve, reject) => {
    setTimeout(() => reject(new ClosedError('Not connected to server')), ms).unref?.();
  });

// What the server and this worker say of the same units, in one: each method
// and event the worker has is the worker's, and the rest of a unit is the
// server's.
const mergeUnits = (theirs, ours) => {
  const units = { ...theirs };
  for (const unit of Object.keys(ours)) {
    const own = ours[unit];
    const other = units[unit] ?? {};
    const merged = { ...other, ...own };
    if (other.on && own.on) merged.on = { ...other.on, ...own.on };
    if (other.emits && own.emits) merged.emits = { ...other.emits, ...own.emits };
    units[unit] = merged;
  }
  return units;
};

// The field a packet of the server's carries its payload in.
const PAYLOADS = { __proto__: null, callback: 'result', data: 'data', event: 'data' };

// The page's packet: JSON text, or an attachments frame carrying one (a
// call with bytes in its args). Anything else — bytes that are no frame,
// text that is no JSON — is null: not a packet.
const parsePacket = (data) => {
  if (typeof data === 'string') return jsonParse(data);
  const view = viewOf(data);
  if (view === null || !isAttachmentsFrame(view)) return null;
  try {
    return decodeAttachments(view);
  } catch {
    return null;
  }
};

class WrpcClientProxy extends Emitter {
  #ports = new Set();
  // The ports whose page reads framed messages — it said revision 2 on its
  // first ping (protocol.md#versioning). A page that did not is a 1.0 page,
  // or one that opted out: a frame from upstream reaches it as JSON.
  #modern = new WeakSet();
  #pending = new Map();
  // The ids of the pages' open subscriptions: what a port's release
  // unsubscribes upstream, where a call is cancelled.
  #feeds = new Set();
  // The ids of the pages' calls in flight: what a lost upstream answers.
  #calls = new Set();
  // Binary streams cross as packets AND raw chunks, and a chunk carries
  // nothing but its stream id — so the id is routed by its announcement.
  // An upload's chunks go up only from the page that announced it; a
  // server stream's go down where its announcement went: to the page that
  // waited on the id, or to every page there was — the pages that HOLD it,
  // a Set that a leaving page is taken out of. A page that connects later
  // was never told of the stream, and is sent none of it.
  #uploads = new Map();
  #downloads = new Map();
  // The server streams whose sender asked to hear when nobody reads them
  // (`cancel` on the announcement): what #drop may answer.
  #askers = new Set();
  // The pages' uploads whose writer listens for a word on its stream
  // (`cancel` on ITS announcement): what a lost upstream, or one that could
  // not be reached, answers — a page of an older release reports such an
  // answer as a callback nobody waited for.
  #hearing = new Set();
  // The asks of the server's that went to several pages, by id: which of them
  // have not answered yet, and whether one was heard (#isSpoken).
  #asks = new Map();
  // How far each page that reads a server stream said it may be sent, and
  // when: download id -> port -> { limit, at }. What goes upstream is the
  // least of them (#say) — the stream reaches every page that holds it, and
  // the slowest reader is the one to wait for.
  #limits = new Map();
  // Whose limit that least one is, by download id — the page the others
  // wait for — and the timer that asks how long it has said nothing
  // (#watchLimits).
  #holders = new Map();
  #ager = null;
  // The connect in progress: pages whose first packets arrive together
  // share it, where each used to open its own upstream socket.
  #opening = null;
  #connection = null;
  #callTimeout = CALL_TIMEOUT;
  #reconnect = null;
  // Forwarded to the connection it owns, where undefined means "the
  // default": heartbeat and logger take a boolean or an object, url is a
  // string; the two that are only ever objects are null when not given.
  #heartbeat = undefined;
  #logger = undefined;
  // The worker's own lines, to the same logger (`logger: false` silences
  // them): what happens between the pages and the socket is seen by no page
  // and by no server.
  #log = null;
  #telemetry = null;
  #encryption = null;
  // The marks of the socket this worker writes to (`ws` of connect()).
  #ws = undefined;
  // That socket is full — its last write answered false and it has not
  // drained — and the pages whose pacing ping waits for it to (#ack).
  #choked = false;
  #waiting = new Set();
  #url = undefined;
  // Whether the connection is another's (`client`): the client this proxy was
  // handed, or the function that answers one (`#source`), and — while it
  // stands on it — what it reaches of it (RELAY in core.js).
  #isShared = false;
  #source = null;
  #client = null;
  #link = null;
  #isClosed = false;
  // The packets of the pages that wait for that client to have connected.
  #parked = [];
  // The streams of the server's nobody was told of yet, on a connection the
  // worker's own code reads streams of too.
  #holds = new Holds((id, { message, code, isTold }) => {
    this.#log.debug({ event: 'proxy.stream.unclaimed', id: shown(id), code });
    if (isTold) this.#answer(id, message, code);
  });
  // The router that runs beside this proxy (`router`), or null: what of a
  // page's packets is its own never waits for a server. Each page has a half
  // of it, made with its first message, over what the page said of itself.
  #local = null;
  #pages = new Map();
  #abouts = new WeakMap();
  // The uploads of the pages nobody was told of yet: a call names the stream
  // it takes, and only the call says whether it runs here or at the server.
  #uploading = new Holds((id, { message, code, isTold, owner }) => {
    this.#log.debug({ event: 'proxy.stream.unclaimed', id: shown(id), code });
    if (isTold) owner.postMessage(JSON.stringify({ type: 'callback', id, error: { message, code } }));
  });
  // What the router has of the units a page asked the server for, by the id
  // of the page's call.
  #merges = new Map();
  // The listeners on the connection, kept to be taken off one that is not
  // this proxy's to close.
  #onDrain = () => this.#unchoke();
  #onClose = () => this.#lose();

  // The control bus: `wrpc:*` objects, a transferred port riding on
  // `wrpc:connect`. On a ServiceWorker (and a dedicated Worker) it is `self`;
  // on a SharedWorker it is the per-page port the `connect` event hands
  // over. Optional chaining because a page can post anything on that port.
  #onControl = null;

  #control(event) {
    const type = event.data?.type;
    if (typeof type === 'string' && type.startsWith('wrpc')) this.#handleEvent(event);
  }

  constructor(options = {}) {
    super({ warn: emitterWarning(options.logger) });
    const { callTimeout, heartbeat, logger, telemetry, url, encryption, ws } = options;
    this.#log = createLoggerWriter(logger);
    if (callTimeout) this.#callTimeout = callTimeout;
    this.#reconnect = normalizeReconnect(options);
    this.#heartbeat = heartbeat;
    // The proxy rebuilds its own options bag, so anything not forwarded here
    // is silently lost on the connection it owns.
    this.#logger = logger;
    this.#telemetry = hasTelemetry(options) ? telemetry : null;
    // The hop that leaves the machine is this worker's, so session
    // encryption (createEncryption) is configured here, not on the page.
    this.#encryption = encryption ?? null;
    this.#ws = ws;
    this.#url = url;
    if (typeof self === 'undefined') {
      throw new ConfigError('WrpcClientProxy must run in a worker context');
    }
    if (options.router !== undefined) {
      this.#local = options.router?.[PAGES] ?? null;
      if (this.#local === null) {
        const instead = "takes createRouterHost(router) ('@alexify/wrpc/worker/router')";
        throw new ConfigError(`WrpcClientProxy: options.router ${instead}`);
      }
    }
    if (options.client !== undefined) {
      checkShared(options);
      this.#isShared = true;
      // A client is taken at once, and not with open(): what the server says
      // from here on may be a page's. And before the pages are listened to —
      // a proxy that is refused must not answer them.
      if (typeof options.client === 'function') this.#source = options.client;
      else this.#adopt(options.client);
    }
    this.#onControl = (event) => this.#control(event);
    // Both listeners, no context sniffing: a ServiceWorker never fires
    // `connect`, a SharedWorker never fires `message` on self.
    self.addEventListener('message', this.#onControl);
    self.addEventListener('connect', (event) => {
      const port = event.ports[0];
      port.addEventListener('message', this.#onControl);
      port.start();
    });
  }

  open() {
    this.#isClosed = false;
    this.#opening ??= this.#open().finally(() => {
      this.#opening = null;
    });
    return this.#opening;
  }

  // Takes its place on the client it was handed. Whether that is connected
  // is the client's own matter: a page's packet waits for it (#upstream).
  #adopt(client) {
    if (typeof client?.[RELAY] !== 'function') {
      throw new ConfigError('WrpcClientProxy: options.client takes a WrpcClient, or a function that answers one');
    }
    if (TAKEN.has(client)) {
      throw new ConfigError('WrpcClientProxy: options.client stands behind another WrpcClientProxy already');
    }
    const link = client[RELAY]({
      packet: (data, packet) => this.#take(data, packet),
      chunk: (view) => this.#takeChunk(view),
      claims: (id) => {
        if (this.#holds.has(id)) this.#hand(id, null);
      },
      moved: () => this.#settle(),
    });
    if (link.isTyped) {
      client[RELAY](null);
      throw new ConfigError(
        'WrpcClientProxy: options.client types its payloads already — make the proxy before it opens',
      );
    }
    TAKEN.add(client);
    this.#link = link;
    this.#client = client;
    this.#connection = client;
    client.on('drain', this.#onDrain);
    client.on('close', this.#onClose);
  }

  // A function is asked for its client when there is none — by open(), and
  // by the first packet for the server — and again once its owner closed that.
  async #openShared() {
    if (this.#source === null) {
      if (this.#link === null) this.#adopt(this.#client);
      return;
    }
    if (this.#link !== null) {
      if (WrpcClient.connections.has(this.#client)) return;
      this.#leave();
    }
    const client = await this.#source();
    if (this.#isClosed) throw new ClosedError(CLOSED);
    this.#adopt(client);
  }

  async #open() {
    if (this.#isShared) return this.#openShared();
    if (this.#connection) {
      if (this.#connection.active) return;
      await this.#connection.open();
      return;
    }
    const protocol = self.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const url = this.#url ?? `${protocol}//${self.location.host}`;
    const options = {
      callTimeout: this.#callTimeout,
      reconnect: this.#reconnect,
      heartbeat: this.#heartbeat,
      logger: this.#logger,
      telemetry: this.#telemetry ?? undefined,
      encryption: this.#encryption ?? undefined,
      ws: this.#ws,
      proxy: (data, packet, chunk) => (chunk ? this.#proxyChunk(data) : this.#proxyPacket(data, packet)),
    };
    this.#connection = await WrpcClient.connect(url, options);
    // What the pages were waiting for died with the connection, and the
    // client above answers only its OWN calls — a page's went up as raw
    // packets. Each page hears it now, where it used to wait out its
    // callTimeout: a call its error, a subscription its end. A reconnect
    // starts with none.
    this.#connection.on('drain', this.#onDrain);
    this.#connection.on('close', this.#onClose);
  }

  #lose() {
    this.#unchoke();
    const error = LOST;
    for (const entry of this.#pending) {
      const id = entry[0];
      if (this.#feeds.has(id)) entry[1].postMessage(JSON.stringify({ type: 'end', id, error }));
      else if (this.#calls.has(id)) {
        entry[1].postMessage(JSON.stringify(this.#merged({ type: 'callback', id, error })));
      }
    }
    // A server stream will send no more: its readable ends now instead of
    // waiting for bytes forever.
    for (const entry of this.#downloads) {
      this.#to(entry[1], JSON.stringify({ type: 'stream', id: entry[0], status: 'terminate' }));
    }
    // And an upload will be taken no further: its writer — which may be
    // held at a limit nobody is left to raise — is told, where it asked.
    for (const entry of this.#uploads) {
      const id = entry[0];
      if (this.#hearing.has(id)) entry[1].postMessage(JSON.stringify({ type: 'callback', id, error }));
    }
    this.#pending.clear();
    this.#feeds.clear();
    this.#calls.clear();
    this.#uploads.clear();
    this.#hearing.clear();
    this.#downloads.clear();
    this.#askers.clear();
    this.#asks.clear();
    this.#merges.clear();
    this.#holds.clear();
    this.#forgetLimits();
  }

  // A page is gone: its port, and everything it was waiting for. What is
  // still running upstream for it is stopped — its subscriptions
  // unsubscribed, its calls cancelled, its uploads terminated (the server
  // would wait for their bytes forever) — instead of running for the life
  // of the connection with nobody to hear the answer.
  #release(port) {
    if (!this.#ports.delete(port)) return;
    this.#waiting.delete(port);
    this.#pages.get(port)?.close();
    this.#pages.delete(port);
    this.#uploading.drop(port);
    const connection = this.#connection;
    const live = connection !== null && connection.active;
    for (const entry of this.#pending) {
      if (entry[1] !== port) continue;
      const id = entry[0];
      this.#pending.delete(id);
      this.#calls.delete(id);
      this.#merges.delete(id);
      const feed = this.#feeds.delete(id);
      const upload = this.#uploads.delete(id);
      if (live) this.#stop(id, feed, upload);
    }
    for (const entry of this.#uploads) {
      if (entry[1] !== port) continue;
      this.#uploads.delete(entry[0]);
      this.#hearing.delete(entry[0]);
    }
    // The page an ask was waiting for: with nobody left to ask, that is said.
    for (const entry of this.#asks) {
      const ask = entry[1];
      if (!ask.waiting.delete(port) || ask.waiting.size > 0) continue;
      this.#asks.delete(entry[0]);
      if (!ask.isAnswered) this.#sayNobody(entry[0], ask.name);
    }
    // What this page said of a server stream no longer holds it back: the
    // readers that are left are the ones to wait for.
    for (const entry of this.#limits) {
      if (!entry[1].delete(port)) continue;
      if (this.#holders.get(entry[0]) === port) this.#holders.delete(entry[0]);
      if (entry[1].size === 0) this.#limits.delete(entry[0]);
      else if (live) this.#say(entry[0], entry[1]);
    }
    // A server stream this page held: with its last holder gone nobody is
    // left to read it, and the server — which went on sending it to a
    // worker that dropped every chunk — is told to stop.
    for (const entry of this.#downloads) {
      if (entry[1].delete(port) && entry[1].size === 0) this.#drop(entry[0]);
    }
  }

  // Stops what still runs upstream under a page's id.
  #stop(id, isFeed, isUpload) {
    let packet = { type: 'cancel', id };
    if (isUpload) packet = { type: 'stream', id, status: 'terminate' };
    else if (isFeed) packet = { type: 'unsubscribe', id };
    this.#connection.send(packet);
  }

  // A server stream nobody holds any more is forgotten, and its sender told
  // — once, and only one that asked: the answer a page gives for a stream
  // its reader let go of, from the worker, for the pages that are gone.
  #drop(id) {
    this.#downloads.delete(id);
    this.#limits.delete(id);
    this.#holders.delete(id);
    if (this.#askers.delete(id)) this.#answer(id, 'Stream is no longer read', 499);
  }

  // A page's answer to an ask that went to several of them: whether it stays
  // here. The first page that HAS an answer gives the server its answer; one
  // without a responder says 501 at once, and used to be that first one, so
  // a server that asked two tabs heard that nobody could tell. The 501 goes
  // up once it is the word of them all.
  #isSpoken({ id, error }, port) {
    const ask = this.#asks.get(id);
    if (ask === undefined) return false;
    ask.waiting.delete(port);
    const isLast = ask.waiting.size === 0;
    if (isLast) this.#asks.delete(id);
    if (ask.isAnswered || (error?.code === 501 && !isLast)) return true;
    ask.isAnswered = true;
    return false;
  }

  #sayNobody(id, name) {
    const { message, code } = noResponder(name);
    this.#answer(id, message, code);
  }

  // The worker's own word on a server stream, said as a page says it: a
  // `callback` error on the stream's id.
  #answer(id, message, code) {
    const connection = this.#connection;
    if (connection === null || !connection.active) return;
    connection.send({ type: 'callback', id, error: { message, code } });
  }

  close() {
    for (const page of this.#pages.values()) page.close();
    this.#pages.clear();
    this.#uploading.close();
    if (this.#isShared) {
      this.#isClosed = true;
      return this.#leave();
    }
    this.#forgetLimits();
    if (!this.#connection) return;
    this.#connection.close();
    this.#connection = null;
  }

  // Off a connection that is not this proxy's to close: what the pages had
  // on it is stopped, they are told as they are told of a lost one, and the
  // client goes on for the code it belongs to.
  #leave() {
    if (this.#link === null) return;
    const client = this.#connection;
    if (client.active) {
      for (const entry of this.#pending) {
        this.#stop(entry[0], this.#feeds.has(entry[0]), this.#uploads.has(entry[0]));
      }
      for (const id of this.#askers) this.#answer(id, 'Stream is no longer read', 499);
      this.#holds.close();
    }
    this.#lose();
    client.off('drain', this.#onDrain);
    client.off('close', this.#onClose);
    client[RELAY](null);
    TAKEN.delete(client);
    this.#link = null;
    this.#settle();
    this.#connection = null;
  }

  #handleEvent(event) {
    const { type } = event.data;
    if (type === 'wrpc:connect') {
      const port = event.ports[0];
      if (!port) throw new ArgumentError('MessagePort not provided');
      this.#ports.add(port);
      if (this.#local !== null) this.#abouts.set(port, event.data);
      port.addEventListener('message', (messageEvent) => {
        // The page's transport says goodbye before it closes its port: a
        // MessagePort's own `close` is what older engines never fire.
        if (messageEvent.data?.type === 'wrpc:close') return void this.#release(port);
        // A failure to forward — nothing to connect to, a packet that is
        // none — answers the caller when there is one, instead of leaving
        // it to its callTimeout, and is never an unhandled rejection.
        this.#handleMessage(messageEvent, port).catch((error) => this.#refuse(messageEvent.data, port, error));
      });
      // Best effort: the page half closing fires `close` here in current
      // engines (and in Node), so a closed tab does not pin its port — or
      // the answers it was still waiting for — for the life of the worker.
      port.addEventListener('close', () => this.#release(port));
      return void port.start();
    }
    if (type === 'wrpc:online') WrpcClient.online();
    else if (type === 'wrpc:offline') WrpcClient.offline();
    else throw new ProtocolError(`Unknown event: ${type}`);
  }

  async #handleMessage(event, port) {
    const { data } = event;
    if (data === undefined) throw new ProtocolError('Message data is undefined');
    const packet = parsePacket(data);
    if (!packet) return this.#upload(data, port);
    // The worker is the page's peer: it answers the page's heartbeat itself
    // rather than paying for a round trip to the server for every port. A
    // ping that names a revision is the page's first, and is answered with
    // this end's: the proxy reads frames, whatever is upstream of it.
    if (packet.type === 'ping') {
      // The ping a page paces what it posts by: answered when this worker
      // has taken it, not before (#ack).
      if (packet.pace === true) return this.#ack(port);
      if (packet.v === undefined) return void port.postMessage('{"type":"pong"}');
      if (packet.v === 2) this.#modern.add(port);
      // Here, and not with its first call: an event of the router's own is for
      // every page there is.
      if (this.#local !== null && !this.#isClosed) this.#pageOf(port);
      // `pace`: a stream's limit is carried both ways from here (#limit,
      // #proxyStream), so the page may ask for one and say its own.
      return void port.postMessage('{"type":"pong","v":2,"pace":true}');
    }
    if (packet.type === 'pong') return void this.#pages.get(port)?.pong();
    if (this.#local === null || this.#isClosed) return this.#relay(data, packet, port);
    if (!Array.isArray(packet)) return this.#route(data, packet, port);
    // A batch goes up without the calls that run here — and whole, as it came,
    // where there are none.
    const rest = [];
    for (const element of packet) {
      const isHere = element && (this.#isHere(element) || this.#isLoad(element));
      if (!isHere) rest.push(element);
      else this.#spawn(this.#route(JSON.stringify(element), element, port), element, port);
    }
    if (rest.length === packet.length) return this.#relayNamed(data, packet, port);
    if (rest.length > 0) return this.#relayNamed(JSON.stringify(rest), rest, port);
  }

  // Runs what a page's message was taken apart into: a part that fails is
  // answered as a message of its own.
  #spawn(work, packet, port) {
    work.catch((error) => this.#refuse(JSON.stringify(packet), port, error));
  }

  // Whether what a packet asks for is the router's own.
  #isHere({ type, method, name }) {
    const target = type === 'event' ? name : method;
    if (type !== 'call' && type !== 'subscribe' && type !== 'event') return false;
    return typeof target === 'string' && this.#local.has(type, target);
  }

  #isLoad({ type, id, method }) {
    return type === 'call' && method === INTROSPECT && Boolean(id);
  }

  // A page's half of the router; a new one for a page the host let go of.
  #pageOf(port) {
    let page = this.#pages.get(port);
    if (page === undefined || page.isGone) {
      page = this.#local.open((data) => port.postMessage(data), this.#modern.has(port) ? 2 : 1, this.#abouts.get(port));
      this.#pages.set(port, page);
    }
    return page;
  }

  // A packet of a page beside a router: run here, or sent on.
  async #route(data, packet, port) {
    const { type, id } = packet;
    const page = this.#pageOf(port);
    if (type === 'stream') return this.#routeStream(data, packet, port);
    if (this.#isHere(packet)) {
      this.#nameUploads(data, packet, port, true);
      return void page.packet(viewOf(data) ?? data);
    }
    if (type === 'callback' && page.answers(packet)) return;
    if ((type === 'cancel' || type === 'unsubscribe') && page.holds(id)) return void page.packet(data);
    if (this.#isLoad(packet)) return this.#introspect(data, packet, port);
    return this.#relayNamed(data, packet, port);
  }

  // An upload waits until a packet names it; what a page says of a stream
  // goes where the stream came from.
  async #routeStream(data, packet, port) {
    const { id, status } = packet;
    const page = this.#pageOf(port);
    if (status === 'limit') {
      if (this.#downloads.has(id)) return this.#limit(packet, port);
      return void page.packet(data);
    }
    if (this.#uploading.has(id)) return void (status && this.#uploading.push(id, data, packet));
    // Of an upload that went up; the router knows what to make of the rest.
    if (status) return this.#uploads.get(id) === port ? this.#relay(data, packet, port) : void page.packet(data);
    if (this.#uploading.size < MAX_STREAMS) return void this.#uploading.open(id, data, packet, port);
    this.#deny(packet, port, 'Too many open streams', 429);
  }

  #relayNamed(data, packet, port) {
    this.#nameUploads(data, packet, port, false);
    return this.#relay(data, packet, port);
  }

  // Hands the uploads a page's packet names to whoever runs the packet, in
  // front of it.
  #nameUploads(data, packet, port, isHere) {
    if (this.#uploading.size === 0) return;
    const ids = this.#uploading.named(data, packet, port);
    if (ids === null) return;
    const page = this.#pageOf(port);
    for (const id of ids) {
      for (const message of this.#uploading.take(id)) {
        const isChunk = message.packet === null;
        if (isHere && isChunk) page.chunk(message.data);
        else if (isHere) page.packet(message.data);
        else if (isChunk) this.#spawn(this.#upload(message.data, port), null, port);
        else this.#spawn(this.#relay(message.data, message.packet, port), message.packet, port);
      }
    }
  }

  // What units there are, asked for by a page's load(): the router's own and
  // the server's in one answer (#merged). Where the server has no word — it is
  // away, or it refuses — the router's stand alone, as long as they are all
  // the page asked for.
  async #introspect(data, packet, port) {
    const { id, args } = packet;
    // Anything but a list asks for all there is, as it does of a server.
    const units = Array.isArray(args) ? args : null;
    const local = this.#local.introspect(units);
    if (Object.keys(local).length === 0) return this.#relay(data, packet, port);
    let isWhole = units !== null;
    if (isWhole) for (const unit of units) if (local[unit] === undefined) isWhole = false;
    this.#checkId(id, port);
    this.#merges.set(id, { local, isWhole });
    try {
      const upstream = this.#upstream();
      await (isWhole ? Promise.race([upstream, late(INTROSPECT_WAIT)]) : upstream);
    } catch (error) {
      if (!isWhole) {
        this.#merges.delete(id);
        throw error;
      }
      return void port.postMessage(JSON.stringify(this.#merged({ type: 'callback', id, error: LOST })));
    }
    if (!this.#ports.has(port)) return void this.#merges.delete(id);
    this.#track(packet, port);
    this.#forward(data, packet);
  }

  // The server's answer to a page's load() with what the router has of the
  // same units; any other answer as it is.
  #merged(packet) {
    const merge = this.#merges.get(packet.id);
    if (merge === undefined) return packet;
    this.#merges.delete(packet.id);
    if (packet.error && !merge.isWhole) return packet;
    const theirs = packet.error ? {} : this.#whole(packet).result;
    if (packet.error) this.#log.debug({ event: 'proxy.introspect.partial', units: Object.keys(merge.local) });
    return { type: 'callback', id: packet.id, result: mergeUnits(theirs, merge.local) };
  }

  // What the server is to hear of a page.
  async #relay(data, packet, port) {
    // A batch — the page's `batch: true` — is its calls in one frame: each
    // is this page's like a call sent alone, and the frame goes up whole.
    // And an event carries no id, by protocol: it is forwarded, answered by
    // nothing. Both used to stop at the id check below and vanish: a page's
    // sendEvent() never reached the server, and every batched call waited
    // out its callTimeout.
    if (Array.isArray(packet)) {
      for (const element of packet) if (element?.id) this.#checkId(element.id, port);
      await this.#upstream();
      if (!this.#ports.has(port)) return;
      for (const element of packet) if (element?.id) this.#track(element, port);
      return void this.#forward(data, packet);
    }
    if (packet.type === 'event') {
      await this.#upstream();
      return void this.#forward(data, packet);
    }
    if (!packet.id) throw new ProtocolError('Invalid JSON packet');
    // An upload is this page's from its announcement to its end — said
    // before the await, so a chunk posted right behind it finds it.
    if (packet.type === 'stream') {
      // The page's word on a stream of the SERVER's: how far it may be
      // sent. Not this page's upload, whatever its id — both ends make ids.
      if (packet.status === 'limit') return this.#limit(packet, port);
      if (!packet.status) {
        if (this.#isTaken(packet.id, port)) return this.#deny(packet, port, 'The id of the stream is taken', 400);
        this.#uploads.set(packet.id, port);
        if (packet.cancel === true) this.#hearing.add(packet.id);
      } else if (this.#uploads.get(packet.id) === port) {
        this.#uploads.delete(packet.id);
        this.#hearing.delete(packet.id);
      }
    }
    if (packet.type === 'callback' && this.#isSpoken(packet, port)) return;
    // A page's word that it no longer reads a server stream is that page's
    // alone while another one reads it (#parted): not the server's to hear.
    if (packet.type === 'callback' && packet.error && this.#parted(packet.id, port)) return;
    if (packet.type === 'call' || packet.type === 'subscribe') this.#checkId(packet.id, port);
    await this.#upstream();
    // The page left while the connection was being made: nobody would hear the
    // answer, and nothing would stop what it asked for.
    if (!this.#ports.has(port)) return;
    this.#track(packet, port);
    this.#forward(data, packet);
  }

  // Whether an id a page made is somebody else's on a connection that is
  // shared: another page's, or the client's own. An answer goes by its id
  // alone, and one id for two askers hands each the other's.
  #isTaken(id, port) {
    if (this.#link === null) return false;
    const owner = this.#pending.get(id);
    return (owner !== undefined && owner !== port) || this.#link.holds(id);
  }

  // As a server refuses it: a generator that repeats is a bug worth seeing.
  #checkId(id, port) {
    if (this.#isTaken(id, port)) throw new WrpcError(`Call ${shown(id)} is already in flight`, { code: 400 });
  }

  // An upload is refused where its writer listens for it.
  #deny({ id, cancel }, port, message, code) {
    if (cancel === true) port.postMessage(JSON.stringify({ type: 'callback', id, error: { message, code } }));
  }

  // Whose answer the packet's id is from now on.
  #track(packet, port) {
    const { id, type } = packet;
    // A stream's end is answered by nothing: the slot its announcement took
    // goes with it. Neither is a callback — the page's answer to an ask, or
    // its word that it no longer reads a server stream: a slot taken for
    // that id would send the stream's terminate to this page alone, when
    // the stream went to every page.
    // And what a page takes back holds no slot of its own: its call has one,
    // or was answered already.
    if (type === 'stream' && packet.status) this.#pending.delete(id);
    else if (type !== 'callback' && type !== 'cancel' && type !== 'unsubscribe') this.#pending.set(id, port);
    if (type === 'subscribe') this.#feeds.add(id);
    else if (type === 'call') this.#calls.add(id);
  }

  // What the page wrote goes upstream as it is: a frame stays a frame —
  // unless the server speaks revision 1 and reads none, where it leaves as
  // the JSON of the packet it carries.
  #forward(data, packet) {
    // A client that was handed over speaks what it was made to: its codec
    // writes the packet anew, and a transport with streams of its own has to
    // see one announced.
    if (this.#link !== null && (this.#connection.codec !== null || packet.type === 'stream')) {
      return this.#sent(this.#link.send(packet));
    }
    if (typeof data === 'string') return void this.#write(data);
    if (this.#connection.revision !== 2) return void this.#write(JSON.stringify(packet));
    this.#write(data instanceof ArrayBuffer ? new Uint8Array(data) : data);
  }

  // What the pages wrote goes up through ONE socket, and that socket says
  // when it is full. A page cannot see it — a port has no `bufferedAmount`
  // — so the worker remembers, and holds back the answer the page paces
  // itself by (#ack): the upload of a page behind a worker used to sit in
  // the worker's socket whole.
  #write(data) {
    this.#sent(this.#connection.write(data));
  }

  #sent(isAccepted) {
    if (isAccepted !== false || this.#choked) return;
    this.#choked = true;
    this.#log.debug({ event: 'proxy.choked', pages: this.#ports.size });
  }

  // The answer to a page's pacing ping (its port's write): given once what
  // the page posted before the ping has gone up — behind the same wait as
  // its packets and its chunks, so a page is not answered a megabyte at a
  // time while this worker is still connecting — and, while the socket is
  // full, once that drained. Answered whatever became of the connection: a
  // page is told of a worker that cannot connect by the calls it refuses,
  // not by a writer parked for good.
  async #ack(port) {
    // Beside a router nothing of a page's may be for the server at all.
    if (this.#local === null || this.#isUploading(port)) {
      try {
        await this.#upstream();
      } catch {
        // Nothing to wait for: the page goes on, into packets that are refused.
      }
    }
    if (this.#choked) return void this.#waiting.add(port);
    port.postMessage(PACE_PONG);
  }

  #isUploading(port) {
    for (const owner of this.#uploads.values()) if (owner === port) return true;
    return false;
  }

  // The socket drained, or is gone: every page that waited for it goes on.
  #unchoke() {
    this.#choked = false;
    for (const port of this.#waiting) port.postMessage(PACE_PONG);
    this.#waiting.clear();
  }

  // The connection the pages' traffic goes up on, opened if it is not.
  async #upstream() {
    if (this.#isClosed) throw new ClosedError(CLOSED);
    await this.open();
    if (this.#link !== null) return this.#usable();
    if (!this.#connection || !this.#connection.active) {
      throw new ClosedError('Not connected to server');
    }
  }

  // Settles once the shared connection may be used: at once, or with the
  // attempt under way. Between two attempts it rejects — the pause is the
  // client's own, and a page's call does not cut it short.
  async #usable() {
    if (this.#link.phase() === DIALLING) await new Promise((resolve) => this.#parked.push(resolve));
    if (this.#link?.phase() !== OPEN) throw new ClosedError('Not connected to server');
  }

  #settle() {
    const parked = this.#parked;
    this.#parked = [];
    for (const resolve of parked) resolve();
  }

  // Not a packet: a chunk of a stream this page announced goes up, behind
  // the same await as the packets around it; anything else is nobody's.
  async #upload(data, port) {
    const view = viewOf(data);
    const id = view === null ? null : chunkDecode(view).id;
    if (id !== null && this.#local !== null) {
      if (this.#uploading.has(id)) return void this.#uploading.push(id, view, null);
      const page = this.#pages.get(port);
      if (page !== undefined && page.holds(id)) return void page.chunk(view);
    }
    if (id === null || this.#uploads.get(id) !== port) throw new ProtocolError('Invalid JSON packet');
    await this.#upstream();
    this.#write(view);
  }

  // The page's call could not be forwarded: it hears a coded error now
  // rather than its callTimeout later. So does the writer of an upload whose
  // announcement could not be — where it listens (`cancel`): the stream is
  // forgotten here, its chunks dropped, and upload() rejects, where it used
  // to resolve with nothing sent. A subscribe is answered with its `end`:
  // dropped, it left the page a feed that looked open and never said a word —
  // and nothing for the page's `retry` to go by. The rest has no caller.
  #refuse(data, port, error) {
    const parsed = parsePacket(data);
    const code = statusIn(error) ?? 503;
    const message = typeof error?.message === 'string' ? error.message : 'Proxy could not forward the call';
    // Every call of a batch is a call that could not be forwarded.
    for (const packet of Array.isArray(parsed) ? parsed : [parsed]) {
      if (!packet || typeof packet.id !== 'string') continue;
      const { id, type } = packet;
      const isUpload = type === 'stream' && !packet.status && this.#uploads.get(id) === port;
      if (isUpload) this.#uploads.delete(id);
      const isFeed = type === 'subscribe';
      if (type !== 'call' && !isFeed && !(isUpload && this.#hearing.delete(id))) continue;
      port.postMessage(JSON.stringify({ type: isFeed ? 'end' : 'callback', id, error: { message, code } }));
    }
  }

  // A page's word on a server stream it reads: how far the stream may be
  // sent. Remembered per page, and what goes up is the least of what the
  // pages reading it said (#say). Only of a stream this page holds, and
  // only a limit: the rest is a page's mistake, and nobody's packet.
  async #limit({ id, limit }, port) {
    const holders = this.#downloads.get(id);
    if (holders === undefined || !holders.has(port) || !isLimit(limit)) return;
    let said = this.#limits.get(id);
    if (said === undefined) {
      said = new Map();
      this.#limits.set(id, said);
    }
    said.set(port, { limit, at: Date.now() });
    if (said.size > 1) this.#watchLimits();
    await this.#upstream();
    // Forgotten meanwhile: the stream ended, or its last reader left.
    if (this.#limits.get(id) === said) this.#say(id, said);
  }

  // Says upstream how far a server stream may be sent: the least of what
  // its readers said (#least). Every word of a page goes up, a repeat too —
  // it is what tells the server that a reader is slow rather than gone.
  #say(id, said) {
    const least = this.#least(id, said);
    if (least !== Infinity) this.#connection.send({ type: 'stream', id, status: 'limit', limit: least });
  }

  // The least of what the pages reading a stream said, or Infinity — and
  // whose it is: the page the others wait for (#holders). THAT page is let
  // go of once it has said nothing for LIMIT_AGE: a tab that froze, or died
  // without closing its port, would hold the stream of the page beside it
  // for good, and a reader that is alive says its limit every ten seconds.
  //
  // Only the page that holds the stream ages. The ones waiting behind it
  // say nothing either — a reader speaks as it reads, and there is nothing
  // for it to read — so a rule that dropped every quiet page dropped the
  // healthy one with the frozen one, and said nothing upstream at all. A
  // page that becomes the one to wait for starts its time then; and one let
  // go of by mistake comes back with its next word, as soon as bytes reach
  // it again.
  #least(id, said) {
    const now = Date.now();
    for (;;) {
      let least = Infinity;
      let holder = null;
      for (const entry of said) {
        if (entry[1].limit >= least) continue;
        least = entry[1].limit;
        holder = entry[0];
      }
      if (holder === null) {
        this.#holders.delete(id);
        return Infinity;
      }
      const word = said.get(holder);
      if (this.#holders.get(id) !== holder) {
        this.#holders.set(id, holder);
        word.at = now;
        return least;
      }
      if (now - word.at <= LIMIT_AGE) return least;
      said.delete(holder);
      this.#holders.delete(id);
      this.#log.debug({ event: 'proxy.limit.aged', id: shown(id), limit: least });
    }
  }

  // Armed while two pages or more read one server stream: each tick asks of
  // every such stream whether the page that holds it is still there
  // (#least), and says the next one's limit upstream when it was let go of —
  // nothing else: a word from here that changed nothing would be the worker
  // answering for pages that are gone. A page says its limit only as it
  // reads, so with the stream held nobody speaks, and nothing but a clock
  // finds the page that never will again: the stream stood until its
  // server stopped it for every page (408), the age of a limit never asked.
  #watchLimits() {
    if (this.#ager !== null) return;
    this.#ager = setTimeout(() => {
      this.#ager = null;
      const connection = this.#connection;
      const live = connection !== null && connection.active;
      let again = false;
      for (const entry of this.#limits) {
        const id = entry[0];
        const said = entry[1];
        if (said.size < 2) continue;
        const holder = this.#holders.get(id);
        const least = this.#least(id, said);
        const moved = least !== Infinity && this.#holders.get(id) !== holder;
        if (live && moved) connection.send({ type: 'stream', id, status: 'limit', limit: least });
        if (said.size > 1) again = true;
      }
      if (again) this.#watchLimits();
    }, LIMIT_TICK);
    // Node: not a reason to keep a process alive. A worker's timer has none.
    this.#ager.unref?.();
  }

  // Every limit, with the connection they were said for.
  #forgetLimits() {
    this.#limits.clear();
    this.#holders.clear();
    if (this.#ager !== null) clearTimeout(this.#ager);
    this.#ager = null;
  }

  // A page's word on a server stream of its own — `callback` with an error
  // on the stream's id: its copy failed, or its reader let go — while
  // another page is known to read that stream (it said a limit). The word
  // is this page's alone then: it is taken out of the pages that hold the
  // stream and of the ones it waits for, told the stream is over for it,
  // and the server hears nothing but how far the others let it go. Sent up
  // as it was, it ended the stream for the page that was reading it.
  //
  // With no other reader known the word goes up as before: a stream nobody
  // reads is the server's to stop. Answers whether it was kept here.
  #parted(id, port) {
    const holders = this.#downloads.get(id);
    const said = this.#limits.get(id);
    if (holders === undefined || said === undefined || !holders.has(port)) return false;
    if (said.size - (said.has(port) ? 1 : 0) === 0) return false;
    holders.delete(port);
    said.delete(port);
    if (this.#holders.get(id) === port) this.#holders.delete(id);
    port.postMessage(JSON.stringify({ type: 'stream', id, status: 'terminate' }));
    const connection = this.#connection;
    if (connection !== null && connection.active) this.#say(id, said);
    return true;
  }

  // A packet of a connection that is shared: true for one that is the pages'
  // alone, false for the client's own — an event is both. The streams it
  // names go first, to whoever is told of them by it (#holds).
  #take(data, packet) {
    const { type, id, name } = packet;
    if (type === 'stream') return this.#takeStream(data, packet);
    if (type !== 'event') {
      const port = this.#pending.get(id);
      if (port !== undefined) this.#name(data, packet, [port]);
      // Nobody's: the answer to a call that was taken back.
      else this.#name(data, packet, this.#link.holds(id) ? null : []);
      if (port === undefined) return false;
      this.#proxyPacket(data, packet);
      return true;
    }
    // The client's own where its code listens, or answers; the pages' else.
    const isAsk = typeof id === 'string' && id !== '';
    const isOwn = this.#ports.size === 0 || (isAsk ? this.#link.responds(name) : this.#link.hears(name));
    this.#name(data, packet, isOwn ? null : this.#ports);
    if (isAsk && isOwn) return false;
    this.#proxyPacket(data, packet);
    return isAsk;
  }

  // Hands the held streams that a packet names to `pages`, or to the client
  // itself (null), before the packet that names them.
  #name(data, packet, pages) {
    if (this.#holds.size === 0) return;
    const ids = this.#holds.named(data, packet);
    if (ids !== null) for (const id of ids) this.#hand(id, pages);
  }

  #hand(id, pages) {
    for (const message of this.#holds.take(id)) {
      const { data, packet } = message;
      if (pages === null) this.#link.receive(data, packet);
      else if (packet === null) this.#proxyChunk(data);
      else if (packet.status) this.#proxyStream(data, packet, undefined);
      else this.#announce(data, packet, new Set(pages));
    }
  }

  // A stream packet of a shared connection. The word on an upload goes to
  // the page that announced it; an announcement says nothing of who asked
  // for the stream, and waits for the packet that does.
  #takeStream(data, packet) {
    const { id, status } = packet;
    const port = this.#pending.get(id);
    if (status === 'limit') {
      if (!this.#uploads.has(id)) return false;
      this.#proxyStream(data, packet, port);
      return true;
    }
    const isHeld = this.#holds.has(id);
    if (!isHeld && !this.#downloads.has(id)) {
      if (status || (port === undefined && this.#link.holds(id))) return false;
      if (this.#isFull(packet)) return true;
      if (port === undefined) this.#holds.open(id, data, packet);
      else this.#announce(data, packet, new Set([port]));
      return true;
    }
    // Announced twice: the stream is the one it was.
    if (!status) return true;
    if (isHeld) this.#holds.push(id, data, packet);
    else this.#proxyStream(data, packet, port);
    return true;
  }

  #takeChunk(view) {
    const { id } = chunkDecode(view);
    if (this.#holds.has(id)) this.#holds.push(id, view, null);
    else if (this.#downloads.has(id)) this.#proxyChunk(view);
    else return false;
    return true;
  }

  // `packet` is the already-parsed form of `data` (the client parses once —
  // for an attachments frame `data` is the frame and `packet` the packet it
  // carries, routed exactly like its JSON twin); it is null when the frame
  // was no packet at all.
  #proxyPacket(data, packet) {
    const parsed = packet ?? (typeof data === 'string' ? jsonParse(data) : null);
    // An array is the answers to a batch, which only a request/response
    // uplink sends back in one frame: each is its own page's, like an answer
    // that came alone — broadcast, every page got every other page's.
    if ((typeof data === 'string' || this.#connection?.codec?.negotiated === true) && Array.isArray(parsed)) {
      for (const element of parsed) if (element) this.#proxyPacket(JSON.stringify(element), element);
      return;
    }
    if (!parsed || Array.isArray(parsed)) return void this.#broadcast(data, parsed);
    const { type, id } = parsed;
    if (type === 'event') {
      if (typeof id === 'string' && id !== '' && this.#ports.size > 1) {
        if (this.#asks.size >= MAX_ASKS) this.#asks.delete(this.#asks.keys().next().value);
        this.#asks.set(id, { name: parsed.name, waiting: new Set(this.#ports), isAnswered: false });
      }
      return void this.#broadcast(data, parsed);
    }
    const port = this.#pending.get(id);
    if (type === 'stream') return void this.#proxyStream(data, parsed, port);
    // Anything with an id nobody waits for — the callback of a page that
    // left, the data of a feed it unsubscribed — is nobody's, and used to go
    // to every page.
    if (!port) return;
    if (this.#merges.has(id)) port.postMessage(JSON.stringify(this.#merged(parsed)));
    else this.#post(port, data, parsed);
    // `end` is a subscription's terminal packet, so it releases its slot the
    // same way a callback does — otherwise every subscription a page opens
    // pins a port reference in the worker for the life of the connection.
    if (type === 'callback' || type === 'end') {
      this.#pending.delete(id);
      this.#feeds.delete(id);
      this.#calls.delete(id);
    }
  }

  // A server stream's packet. Its announcement is where its chunks will
  // follow: the page that waited on the id, or — a server-opened stream is
  // for whichever page picks it up, its callback carried the id — every
  // page there is. Its end goes where the stream went.
  #proxyStream(data, parsed, port) {
    const { id, status } = parsed;
    // The server's word on an upload: how far its page may send it. To the
    // page that announced it and no other — and before anything below, which
    // is about the server's own streams, takes the id for one of those.
    if (status === 'limit') {
      const owner = this.#uploads.get(id);
      if (owner !== undefined) this.#post(owner, data, parsed);
      return;
    }
    if (status) {
      // Where the stream went — or, for one this worker saw no announcement
      // of, to the page that waits on the id. One nobody holds and nobody
      // waits for is nobody's: it used to go to every page, each of which
      // had never heard of the stream.
      const holders = this.#downloads.get(id) ?? (port ? [port] : null);
      this.#downloads.delete(id);
      this.#askers.delete(id);
      this.#limits.delete(id);
      this.#holders.delete(id);
      if (holders !== null) for (const each of holders) this.#post(each, data, parsed);
      if (port && (status === 'end' || status === 'terminate')) this.#pending.delete(id);
      return;
    }
    if (!this.#isFull(parsed)) this.#announce(data, parsed, new Set(port ? [port] : this.#ports));
  }

  // Capped, as a page caps what its server opens on it: every stream the
  // server announces and does not end is an entry here, and the server
  // alone decides how many — two hundred thousand of them were 48 MiB in
  // the worker, each posted to every page. Past the cap an announcement
  // is handed to nobody, and a sender that asked to hear is answered as a
  // page would answer it.
  #isFull({ id, cancel }) {
    if (this.#downloads.size + this.#holds.size < MAX_STREAMS) return false;
    if (cancel === true) this.#answer(id, 'Too many open streams', 429);
    return true;
  }

  // From here on the stream is `holders`', and its chunks follow them.
  #announce(data, parsed, holders) {
    const { id } = parsed;
    this.#downloads.set(id, holders);
    if (parsed.cancel === true) this.#askers.add(id);
    // No page at all: nobody will read it, and the server is told at once.
    if (holders.size === 0) return void this.#drop(id);
    for (const each of holders) this.#post(each, data, parsed);
  }

  // A chunk of a server stream: where its announcement went, or nowhere
  // for a stream that was never announced, or already ended.
  #proxyChunk(view) {
    const holders = this.#downloads.get(chunkDecode(view).id);
    if (holders !== undefined) this.#to(holders, view);
  }

  // As it is, to each of the pages that hold a stream.
  #to(holders, message) {
    for (const port of holders) port.postMessage(message);
  }

  // One message to one page. `parsed` is the packet `data` carries when it
  // is a frame: a page that reads no frames is posted the packet's JSON —
  // what a revision-1 server would have sent it.
  #post(port, data, parsed) {
    // An uplink that negotiated a packet codec reads and writes its own
    // wire; a page is posted the packet as JSON — or as an attachments frame
    // where it holds bytes and the page reads frames: a port speaks JSON.
    // So is an answer out of a batch a shared client took apart (no `data`).
    if (parsed !== null && (data === null || (this.#connection?.codec ?? null) !== null)) {
      const packet = this.#whole(parsed);
      const frames = this.#modern.has(port) && hasBytes(packet);
      return void port.postMessage(frames ? encodeAttachments(packet) : JSON.stringify(packet));
    }
    const framed = typeof data !== 'string' && parsed !== null && !this.#modern.has(port);
    port.postMessage(framed ? JSON.stringify(parsed) : data);
  }

  // A packet with its payload in place: a client with preParsing hooks reads
  // it apart from the rest (raw.js), and a page's own hooks are its own.
  #whole(packet) {
    const field = PAYLOADS[packet.type];
    if (this.#link === null || field === undefined || packet.error) return packet;
    return { ...packet, [field]: this.#link.payloadOf(packet, field) };
  }

  #broadcast(data, parsed = null) {
    for (const port of this.#ports) this.#post(port, data, parsed);
  }
}

module.exports = { WrpcClientProxy };
