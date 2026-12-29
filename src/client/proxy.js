'use strict';

// The worker-side proxy (Service Worker, SharedWorker or dedicated Worker):
// forwards packets between a page's WrpcClient and a worker-held
// connection — one it dials itself (`url`), or the one of a WrpcClient the
// worker's own code uses as well (`client`), which it stands on through the
// client's RELAY method and nothing else.

const { Emitter, jsonParse, checkLimit } = require('../utils.js');
const {
  WrpcClient,
  CALL_TIMEOUT,
  CONNECT_TIMEOUT,
  RELAY,
  DIALLING,
  OPEN,
  hasTelemetry,
  normalizeReconnect,
  noResponder,
  viewOf,
} = require('./core.js');
const { Holds } = require('./holds.js');
const { Limits } = require('./limits.js');
const { LOST, Local } = require('./local.js');
const { Page } = require('./page.js');
const { PAGES } = require('./pages.js');
const { isAttachmentsFrame, decodeAttachments, hasBytes, encodeAttachments } = require('../attachments.js');
const { chunkDecode } = require('../chunks.js');
const { MAX_STREAMS, isLimit, shown } = require('../streams.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { lineLevels } = require('../line-levels.js');
const { ConfigError, WrpcError, ClosedError, ProtocolError, statusIn } = require('../errors.js');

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
// What a page is told where the worker's own failure is not its to read.
const UNSENT = 'Proxy could not forward the call';

// The listeners of a worker scope, put there once — with its first proxy —
// and handing every control message (`wrpc:*`, a transferred port riding on
// `wrpc:connect`) to the ONE proxy that is open in it. On a ServiceWorker
// (and a dedicated Worker) the bus is `self`; on a SharedWorker it is the
// per-page port the `connect` event hands over, and that event comes once
// for a page: listeners that were a proxy's own left the proxy made after it
// deaf to every page that was there already, while the one that was closed
// went on answering them. Optional chaining because a page can post anything.
const SCOPES = new WeakMap();

const scopeOf = (target) => {
  let scope = SCOPES.get(target);
  if (scope !== undefined) return scope;
  scope = { owner: null, control: null };
  const onControl = (event) => {
    const type = event.data?.type;
    if (typeof type === 'string' && type.startsWith('wrpc')) scope.control?.(event);
  };
  // Both listeners, no context sniffing: a ServiceWorker never fires
  // `connect`, a SharedWorker never fires `message` on self.
  target.addEventListener('message', onControl);
  target.addEventListener('connect', (event) => {
    const port = event.ports[0];
    port.addEventListener('message', onControl);
    port.start();
  });
  SCOPES.set(target, scope);
  return scope;
};

// A function of the application's, asked for at most `ms`: one that never
// answers held every page behind it for good, and was never asked again.
const within = async (pending, ms) => {
  let timer = null;
  const expired = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new ClosedError('The client of the proxy was not there in time')), ms);
    timer.unref?.();
  });
  try {
    return await Promise.race([pending, expired]);
  } finally {
    clearTimeout(timer);
  }
};

// The options of a proxy that is handed its connection: the rest are the
// connection's, and the client has them already.
const SHARED_KEYS = new Set(['client', 'router', 'logger', 'pages']);

// What ONE page may have on the connection at a time (`pages`): its calls in
// flight, its open subscriptions, its uploads — the connection is one for the
// worker and every page, the server counts them together, and a page that
// took all of it took it from the worker's own work. And how long a page may
// say nothing before it is let go of (`idleTimeout`, 0 for never): one that
// went without a goodbye, on an engine that does not say so, had its calls
// and feeds — and beside a router its client and its rooms there — until the
// worker ended. Nothing of it unless asked for.
const PAGE_LIMITS = ['maxCalls', 'maxSubscriptions', 'maxStreams', 'idleTimeout'];
const NO_LIMITS = Object.freeze({ maxCalls: Infinity, maxSubscriptions: Infinity, maxStreams: Infinity });

const limitsOf = (pages) => {
  if (pages === undefined) return { quota: NO_LIMITS, idleTimeout: 0 };
  if (pages === null || typeof pages !== 'object' || Array.isArray(pages)) {
    throw new ConfigError('WrpcClientProxy: options.pages must be an object');
  }
  const quota = { ...NO_LIMITS };
  let idleTimeout = 0;
  for (const key of Object.keys(pages)) {
    if (!PAGE_LIMITS.includes(key)) {
      throw new ConfigError(`WrpcClientProxy: options.pages.${key} is not an option: ${PAGE_LIMITS.join(', ')}`);
    }
    if (pages[key] === undefined) continue;
    const value = checkLimit('WrpcClientProxy', `options.pages.${key}`, pages[key]);
    if (key === 'idleTimeout') idleTimeout = value <= 2 ** 31 - 1 ? value : 0;
    else quota[key] = value;
  }
  return { quota, idleTimeout };
};

// What a page that was let go of for its silence is told of all it had: the
// worker is there, and its next packet brings it back.
const QUIET = Object.freeze({ message: 'The worker let go of a page that said nothing', code: 503 });
// As a server says each: a page over its share is refused in a server's words.
const OVER = Object.freeze({
  __proto__: null,
  call: 'Too many calls',
  subscribe: 'Too many subscriptions',
  stream: 'Too many open streams',
});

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

// As a server refuses an id that is in flight: a generator that repeats is a
// bug worth seeing, for a page and for the worker's own code alike.
const inFlight = (id) => new WrpcError(`Call ${shown(id)} is already in flight`, { code: 400 });

const checkClient = (client) => {
  if (typeof client?.[RELAY] === 'function') return;
  throw new ConfigError('WrpcClientProxy: options.client takes a WrpcClient, or a function that answers one');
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
  // The pages there are, by their ports (Page in ./page.js): what one page
  // has — whether it reads framed messages, its calls, its feeds, its half
  // of a router — is on its record.
  #pages = new Map();
  // Whose answer an id is: the page that asked.
  #pending = new Map();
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
  // the least of it, which is what goes upstream (Limits in ./limits.js).
  #limits = null;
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
  // drained: the pages whose pacing ping waits for it to are marked
  // (`isWaiting`, #ack).
  #choked = false;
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
  // How many streams of the server's there may be at once, held and handed
  // on: the client's own `maxStreams`, where the connection is a client's.
  #maxStreams = MAX_STREAMS;
  // The streams of the server's nobody was told of yet, on a connection the
  // worker's own code reads streams of too.
  #holds = new Holds((id, { message, code, isTold }) => {
    this.#line('proxy.stream.unclaimed', { id: shown(id), code });
    if (isTold) this.#answer(id, message, code);
  });
  // The level of a line about what a page or the server made this worker do
  // (#line).
  #levels = lineLevels();
  // What one page may have upstream at a time, how long it may say nothing,
  // and the timer that looks (`pages`, limitsOf).
  #quota = NO_LIMITS;
  #idleTimeout = 0;
  #idler = null;
  // The pages let go of for their silence: off the list, their ports still
  // listened to — what close() has to close as well.
  #away = new Set();
  // The router that runs beside this proxy (`router`), or null: what of a
  // page's packets is its own never waits for a server (Local in ./local.js).
  // Each page has a half of it, made with its first message, over what the
  // page said of itself.
  #local = null;
  // The listeners on the connection, kept to be taken off it: one that is
  // not this proxy's to close, and one it closed — whose `close`, coming
  // late, would tell the pages of the connection made after it.
  #onDrain = () => this.#unchoke();
  #onClose = () => this.#lose();
  // The worker scope this proxy is the open one of, from its making to its
  // close() (scopeOf).
  #scope = null;

  constructor(options = {}) {
    super({ warn: emitterWarning(options.logger) });
    const { callTimeout, heartbeat, logger, telemetry, url, encryption, ws } = options;
    this.#log = createLoggerWriter(logger);
    this.#limits = new Limits({
      log: this.#log,
      send: (packet) => this.#connection.send(packet),
      isLive: () => this.#isLive(),
    });
    const { quota, idleTimeout } = limitsOf(options.pages);
    this.#quota = quota;
    this.#idleTimeout = idleTimeout;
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
    const { client } = options;
    if (client !== undefined) {
      checkShared(options);
      if (typeof client !== 'function') checkClient(client);
    }
    if (options.router !== undefined) this.#local = this.#beside(options.router);
    // What is wrong with the options is said first; then, and before a client
    // is taken — a proxy that is refused stands on none — whether this worker
    // has a proxy already.
    this.#scope = scopeOf(self);
    this.#checkScope();
    if (client !== undefined) {
      this.#isShared = true;
      // A client is taken at once, and not with open(): what the server says
      // from here on may be a page's. And before the pages are listened to —
      // a proxy that is refused must not answer them.
      if (typeof client === 'function') this.#source = client;
      else this.#adopt(client);
    }
    this.#claim();
  }

  /** How many pages are connected. */
  get pages() {
    return this.#pages.size;
  }

  /**
   * What waits here until a packet says whose it is: the streams of the
   * server's on a connection that is shared, the uploads of the pages beside a
   * router — how many, and the bytes they hold.
   */
  get held() {
    const uploading = this.#local?.uploading;
    return {
      streams: this.#holds.size + (uploading?.size ?? 0),
      bytes: this.#holds.bytes + (uploading?.bytes ?? 0),
    };
  }

  // A line about what a page — or the server — made this worker do, and can
  // make it do in a loop: a warning the first time, debug for ten seconds
  // after it. A stream that was lost, a packet that was refused: each was a
  // debug line, or none, and a console showed nothing of a worker that
  // dropped what its pages asked for.
  #line(event, fields) {
    this.#log[this.#levels(event)]({ event, ...fields });
  }

  // Two proxies in one worker would each take every page: a call ran twice.
  #checkScope() {
    const { owner } = this.#scope;
    if (owner !== null && owner !== this) {
      throw new ConfigError('WrpcClientProxy: another proxy is open in this worker — close() it first');
    }
  }

  // From here on the pages of this worker are this proxy's.
  #claim() {
    this.#scope.owner = this;
    this.#scope.control = (event) => this.#handleEvent(event);
  }

  // The router's half of this proxy, over what of the proxy it needs: the
  // packets that turn out to be the server's go back through here.
  #beside(router) {
    const face = router?.[PAGES] ?? null;
    if (face === null) {
      const instead = "takes createRouterHost(router) ('@alexify/wrpc/worker/router')";
      throw new ConfigError(`WrpcClientProxy: options.router ${instead}`);
    }
    return new Local(face, {
      log: this.#log,
      line: (event, fields) => this.#line(event, fields),
      relay: (data, packet, page) => this.#relay(data, packet, page),
      upload: (data, page) => this.#upload(data, page),
      limit: (packet, page) => this.#limit(packet, page),
      send: (data, packet, page) => {
        this.#track(packet, page);
        this.#forward(data, packet);
      },
      reads: (id) => this.#downloads.has(id),
      sends: (id, page) => this.#uploads.get(id) === page,
      checkId: (id, page) => this.#checkId(id, page),
      upstream: () => this.#upstream(),
      deny: (packet, page, message, code) => this.#deny(packet, page, message, code),
      refuse: (packet, page, error) => this.#refuse(JSON.stringify(packet), page, error),
      whole: (packet) => this.#whole(packet),
    });
  }

  // Also what brings a proxy back that was closed: the pages dial again by
  // themselves, as they do a worker that was replaced.
  open() {
    if (this.#isClosed) {
      this.#checkScope();
      this.#claim();
      this.#isClosed = false;
    }
    this.#opening ??= this.#open().finally(() => {
      this.#opening = null;
    });
    return this.#opening;
  }

  // Takes its place on the client it was handed. Whether that is connected
  // is the client's own matter: a page's packet waits for it (#upstream).
  #adopt(client) {
    checkClient(client);
    if (TAKEN.has(client)) {
      throw new ConfigError('WrpcClientProxy: options.client stands behind another WrpcClientProxy already');
    }
    const link = client[RELAY]({
      packet: (data, packet) => this.#take(data, packet),
      chunk: (view) => this.#takeChunk(view),
      claims: (id) => {
        if (this.#holds.has(id)) this.#hand(id, null);
      },
      taken: (id) => (this.#pending.has(id) || this.#uploads.has(id) ? inFlight(id) : null),
      moved: () => this.#settle(),
    });
    if (link.isTyped) {
      client[RELAY](null);
      throw new ConfigError(
        'WrpcClientProxy: options.client types its payloads already — make the proxy before it opens',
      );
    }
    TAKEN.add(client);
    // What is held for this client is held within what it holds itself.
    this.#holds.bound(link.limits);
    this.#maxStreams = link.limits.maxStreams;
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
    // The function's own throw is a rejection like its promise's.
    const client = await within(Promise.resolve().then(this.#source), CONNECT_TIMEOUT);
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
    const connection = await WrpcClient.connect(url, options);
    // Closed while it dialled: nobody is left to use what came of it.
    if (this.#isClosed) {
      connection.close();
      throw new ClosedError(CLOSED);
    }
    this.#connection = connection;
    // What the pages were waiting for died with the connection, and the
    // client above answers only its OWN calls — a page's went up as raw
    // packets. Each page hears it now, where it used to wait out its
    // callTimeout: a call its error, a subscription its end. A reconnect
    // starts with none.
    this.#connection.on('drain', this.#onDrain);
    this.#connection.on('close', this.#onClose);
  }

  // Whether there is a connection to say anything on.
  #isLive() {
    const connection = this.#connection;
    return connection !== null && connection.active;
  }

  #lose() {
    this.#unchoke();
    const error = LOST;
    for (const entry of this.#pending) {
      const id = entry[0];
      const page = entry[1];
      if (page.feeds.has(id)) page.post(JSON.stringify({ type: 'end', id, error }));
      else if (page.calls.has(id)) page.post(JSON.stringify(this.#merged({ type: 'callback', id, error })));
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
      if (this.#hearing.has(id)) entry[1].post(JSON.stringify({ type: 'callback', id, error }));
    }
    this.#pending.clear();
    for (const page of this.#pages.values()) {
      page.calls.clear();
      page.feeds.clear();
    }
    this.#uploads.clear();
    this.#hearing.clear();
    this.#downloads.clear();
    this.#askers.clear();
    this.#asks.clear();
    this.#local?.lost();
    this.#holds.clear();
    this.#limits.clear();
  }

  // A page is gone: its port, and everything it was waiting for. What is
  // still running upstream for it is stopped — its subscriptions
  // unsubscribed, its calls cancelled, its uploads terminated (the server
  // would wait for their bytes forever) — instead of running for the life
  // of the connection with nobody to hear the answer.
  #release(page) {
    if (page.isGone) return;
    page.isGone = true;
    page.isWaiting = false;
    this.#pages.delete(page.port);
    this.#local?.release(page);
    const live = this.#isLive();
    for (const entry of this.#pending) {
      if (entry[1] !== page) continue;
      const id = entry[0];
      this.#pending.delete(id);
      this.#local?.forget(id);
      const feed = page.feeds.has(id);
      const upload = this.#uploads.delete(id);
      if (upload) this.#hearing.delete(id);
      if (live) this.#stop(id, feed, upload);
    }
    page.calls.clear();
    page.feeds.clear();
    for (const entry of this.#uploads) {
      if (entry[1] !== page) continue;
      this.#uploads.delete(entry[0]);
      this.#hearing.delete(entry[0]);
    }
    // The page an ask was waiting for: with nobody left to ask, that is said.
    for (const entry of this.#asks) {
      const ask = entry[1];
      if (!ask.waiting.delete(page) || ask.waiting.size > 0) continue;
      this.#asks.delete(entry[0]);
      if (!ask.isAnswered) this.#sayNobody(entry[0], ask.name);
    }
    // What this page said of a server stream no longer holds it back: the
    // readers that are left are the ones to wait for.
    this.#limits.release(page, live);
    // A server stream this page held: with its last holder gone nobody is
    // left to read it, and the server — which went on sending it to a
    // worker that dropped every chunk — is told to stop.
    for (const entry of this.#downloads) {
      if (entry[1].delete(page) && entry[1].size === 0) this.#drop(entry[0]);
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
    this.#limits.forget(id);
    if (this.#askers.delete(id)) this.#answer(id, 'Stream is no longer read', 499);
  }

  // A page's answer to an ask that went to several of them: whether it stays
  // here. The first page that HAS an answer gives the server its answer; one
  // without a responder says 501 at once, and used to be that first one, so
  // a server that asked two tabs heard that nobody could tell. The 501 goes
  // up once it is the word of them all.
  #isSpoken({ id, error }, page) {
    const ask = this.#asks.get(id);
    if (ask === undefined) return false;
    ask.waiting.delete(page);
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
    if (this.#isLive()) this.#connection.send({ type: 'callback', id, error: { message, code } });
  }

  // The end of this proxy, until an open(): the worker scope is let go of —
  // another proxy may be made in it — every page is told what will not be
  // answered any more, and its port is closed, so that the page dials again
  // and finds whoever listens then. A closed proxy used to keep its
  // listeners: it answered the pages of the proxy made after it, with a 503
  // that came before the answer; and one that dialled for itself connected
  // again with a page's next packet.
  close() {
    if (this.#isClosed) return;
    this.#isClosed = true;
    this.#scope.owner = null;
    this.#scope.control = null;
    for (const page of this.#pages.values()) {
      page.half?.close();
      page.half = null;
    }
    this.#local?.close();
    if (this.#isShared) this.#leave();
    else this.#hangUp();
    for (const page of this.#pages.values()) this.#part(page);
    for (const page of this.#away) this.#part(page);
    this.#pages.clear();
    this.#away.clear();
    clearTimeout(this.#idler);
    this.#idler = null;
  }

  // The end of a page's port, with this proxy.
  #part(page) {
    page.isGone = true;
    page.isAway = false;
    page.port.removeEventListener('message', page.onMessage);
    page.port.removeEventListener('close', page.onClose);
    page.port.close();
  }

  // The end of a connection this proxy dialled for itself.
  #hangUp() {
    const connection = this.#connection;
    this.#lose();
    if (connection === null) return;
    connection.off('drain', this.#onDrain);
    connection.off('close', this.#onClose);
    connection.close();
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
        this.#stop(entry[0], entry[1].feeds.has(entry[0]), this.#uploads.has(entry[0]));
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

  // A control message of the worker scope. One that is none — a type nobody
  // knows, a connect without its port — is a page's mistake and a line: thrown
  // from here it was an uncaught exception of the worker, for any page to
  // cause.
  #handleEvent(event) {
    const { type } = event.data;
    if (type === 'wrpc:online') return void WrpcClient.online();
    if (type === 'wrpc:offline') return void WrpcClient.offline();
    const port = type === 'wrpc:connect' ? event.ports?.[0] : undefined;
    if (!port) return void this.#line('proxy.control', { type: shown(type) });
    const page = new Page(port);
    if (this.#local !== null) page.about = event.data;
    this.#pages.set(port, page);
    page.onMessage = (messageEvent) => {
      if (this.#idleTimeout > 0) this.#heard(page);
      // The page's transport says goodbye before it closes its port: a
      // MessagePort's own `close` is what older engines never fire.
      if (messageEvent.data?.type === 'wrpc:close') return void this.#release(page);
      // A failure to forward — nothing to connect to, a packet that is
      // none — answers the caller when there is one, instead of leaving
      // it to its callTimeout, and is never an unhandled rejection.
      this.#handleMessage(messageEvent, page).catch((error) => this.#refuse(messageEvent.data, page, error));
    };
    // Best effort: the page half closing fires `close` here in current
    // engines (and in Node), so a closed tab does not pin its port — or
    // the answers it was still waiting for — for the life of the worker.
    page.onClose = () => {
      this.#away.delete(page);
      this.#release(page);
    };
    port.addEventListener('message', page.onMessage);
    port.addEventListener('close', page.onClose);
    port.start();
    if (this.#idleTimeout > 0) this.#heard(page);
  }

  // A page said something: it is there. One that was let go of for its
  // silence is back, with nothing of what it had — it was told so.
  #heard(page) {
    page.heardAt = Date.now();
    if (page.isAway) {
      page.isAway = false;
      page.isGone = false;
      this.#away.delete(page);
      this.#pages.set(page.port, page);
    }
    this.#watchPages();
  }

  // Armed while there are pages and `pages.idleTimeout` asks for it: each
  // tick lets go of the pages that said nothing for that long — not a ping
  // of their heartbeat, not a word on a stream they read.
  #watchPages() {
    if (this.#idler !== null || this.#pages.size === 0) return;
    this.#idler = setTimeout(
      () => {
        this.#idler = null;
        const now = Date.now();
        for (const page of this.#pages.values()) if (now - page.heardAt >= this.#idleTimeout) this.#letGo(page);
        this.#watchPages();
      },
      Math.ceil(this.#idleTimeout / 2),
    );
    // Node: not a reason to keep a process alive. A worker's timer has none.
    this.#idler.unref?.();
  }

  // A page that said nothing for too long is released as one that left —
  // what it had upstream is stopped, its half of a router closed — but for
  // two things: it is TOLD, of every call, feed and stream it had, because a
  // tab that was only frozen reads that when it wakes, and its `retry` goes
  // by it; and its port stays listened to, so its next message brings it back.
  #letGo(page) {
    const error = QUIET;
    for (const id of page.feeds) page.post(JSON.stringify({ type: 'end', id, error }));
    for (const id of page.calls) page.post(JSON.stringify(this.#merged({ type: 'callback', id, error })));
    for (const entry of this.#uploads) {
      const id = entry[0];
      if (entry[1] === page && this.#hearing.has(id)) page.post(JSON.stringify({ type: 'callback', id, error }));
    }
    for (const entry of this.#downloads) {
      if (entry[1].has(page)) page.post(JSON.stringify({ type: 'stream', id: entry[0], status: 'terminate' }));
    }
    this.#line('proxy.page.idle', { ms: this.#idleTimeout });
    this.#release(page);
    page.isAway = true;
    this.#away.add(page);
  }

  async #handleMessage(event, page) {
    const { data } = event;
    if (data === undefined) throw new ProtocolError('Message data is undefined');
    const packet = parsePacket(data);
    if (!packet) return this.#upload(data, page);
    // The router's half, where a page's packet may be for it.
    const local = this.#isClosed ? null : this.#local;
    // The worker is the page's peer: it answers the page's heartbeat itself
    // rather than paying for a round trip to the server for every port. A
    // ping that names a revision is the page's first, and is answered with
    // this end's: the proxy reads frames, whatever is upstream of it.
    if (packet.type === 'ping') {
      // The ping a page paces what it posts by: answered when this worker
      // has taken it, not before (#ack).
      if (packet.pace === true) return this.#ack(page);
      if (packet.v === undefined) return void page.post('{"type":"pong"}');
      if (packet.v === 2) page.isModern = true;
      // Here, and not with its first call: an event of the router's own is for
      // every page there is.
      if (local !== null) local.halfOf(page);
      // `pace`: a stream's limit is carried both ways from here (#limit,
      // #proxyStream), so the page may ask for one and say its own.
      return void page.post('{"type":"pong","v":2,"pace":true}');
    }
    if (packet.type === 'pong') return void page.half?.pong();
    if (local === null) return this.#relay(data, packet, page);
    if (!Array.isArray(packet)) return local.route(data, packet, page);
    // A batch goes up without the calls that run here — and whole, as it came,
    // where there are none.
    const rest = [];
    for (const element of packet) {
      const isHere = element && (local.isHere(element) || local.isLoad(element));
      if (!isHere) rest.push(element);
      else this.#spawn(local.route(JSON.stringify(element), element, page), element, page);
    }
    if (rest.length === packet.length) return local.relay(data, packet, page);
    if (rest.length > 0) return local.relay(JSON.stringify(rest), rest, page);
  }

  // Runs what a page's message was taken apart into: a part that fails is
  // answered as a message of its own.
  #spawn(work, packet, page) {
    work.catch((error) => this.#refuse(JSON.stringify(packet), page, error));
  }

  // The server's answer to a page's load() with what a router beside this
  // proxy has of the same units; any other answer as it is.
  #merged(packet) {
    return this.#local === null ? packet : this.#local.merged(packet);
  }

  // What the server is to hear of a page.
  async #relay(data, packet, page) {
    // A batch — the page's `batch: true` — is its calls in one frame: each
    // is this page's like a call sent alone, and the frame goes up whole.
    // And an event carries no id, by protocol: it is forwarded, answered by
    // nothing. Both used to stop at the id check below and vanish: a page's
    // sendEvent() never reached the server, and every batched call waited
    // out its callTimeout.
    if (Array.isArray(packet)) {
      for (const element of packet) if (element?.id) this.#checkId(element.id, page);
      let admitted = 0;
      try {
        for (; admitted < packet.length; admitted++) this.#admit(packet[admitted] ?? {}, page);
        await this.#upstream();
      } catch (error) {
        while (admitted-- > 0) this.#dismiss(packet[admitted] ?? {}, page);
        throw error;
      }
      if (page.isGone) return;
      for (const element of packet) if (element?.id) this.#track(element, page);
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
      if (packet.status === 'limit') return this.#limit(packet, page);
      if (!packet.status) {
        if (this.#isTaken(packet.id, page)) return this.#deny(packet, page, 'The id of the stream is taken', 400);
        if (this.#isOver(page)) return this.#deny(packet, page, OVER.stream, 429);
        this.#uploads.set(packet.id, page);
        if (packet.cancel === true) this.#hearing.add(packet.id);
      } else if (this.#uploads.get(packet.id) === page) {
        this.#uploads.delete(packet.id);
        this.#hearing.delete(packet.id);
      }
    }
    if (packet.type === 'callback' && this.#isSpoken(packet, page)) return;
    // A page's word that it no longer reads a server stream is that page's
    // alone while another one reads it (#parted): not the server's to hear.
    if (packet.type === 'callback' && packet.error && this.#parted(packet.id, page)) return;
    if (packet.type === 'call' || packet.type === 'subscribe') this.#checkId(packet.id, page);
    this.#admit(packet, page);
    try {
      await this.#upstream();
    } catch (error) {
      this.#dismiss(packet, page);
      throw error;
    }
    // The page left while the connection was being made: nobody would hear the
    // answer, and nothing would stop what it asked for.
    if (page.isGone) return;
    this.#track(packet, page);
    this.#forward(data, packet);
  }

  // One call or subscription more of a page's, within its share of the
  // connection (`pages`) — and its from here on, not from the moment it goes
  // up: a page that asked a thousand things while the worker dialled had them
  // all sent the moment it connected. Refused as a server refuses one too many.
  #admit({ type, id }, page) {
    if (type !== 'call' && type !== 'subscribe') return;
    const isCall = type === 'call';
    const asked = isCall ? page.calls : page.feeds;
    const max = isCall ? this.#quota.maxCalls : this.#quota.maxSubscriptions;
    if (asked.size >= max) throw new WrpcError(OVER[type], { code: 429 });
    asked.add(id);
  }

  // What was admitted did not go up after all.
  #dismiss({ type, id }, page) {
    if (type === 'call') page.calls.delete(id);
    else if (type === 'subscribe') page.feeds.delete(id);
  }

  // Whether a page has as many uploads on the connection as it may.
  #isOver(page) {
    const max = this.#quota.maxStreams;
    if (max === Infinity) return false;
    let count = 0;
    for (const owner of this.#uploads.values()) if (owner === page) count++;
    return count >= max;
  }

  // Whether an id a page made is somebody else's on a connection that is
  // shared: another page's, or the client's own. An answer goes by its id
  // alone, and one id for two askers hands each the other's.
  #isTaken(id, page) {
    if (this.#link === null) return false;
    const owner = this.#pending.get(id);
    return (owner !== undefined && owner !== page) || this.#link.holds(id);
  }

  // As a server refuses it: a generator that repeats is a bug worth seeing.
  #checkId(id, page) {
    if (this.#isTaken(id, page)) throw inFlight(id);
  }

  // An upload is refused where its writer listens for it.
  #deny({ id, cancel }, page, message, code) {
    this.#line(code === 429 ? 'proxy.stream.capacity' : 'proxy.refused', { id: shown(id), code });
    if (cancel === true) page.post(JSON.stringify({ type: 'callback', id, error: { message, code } }));
  }

  // Whose answer the packet's id is from now on.
  #track(packet, page) {
    const { id, type } = packet;
    // A stream's end is answered by nothing: the slot its announcement took
    // goes with it. Neither is a callback — the page's answer to an ask, or
    // its word that it no longer reads a server stream: a slot taken for
    // that id would send the stream's terminate to this page alone, when
    // the stream went to every page.
    // And what a page takes back holds no slot of its own: its call has one,
    // or was answered already.
    if (type === 'stream' && packet.status) this.#forget(id);
    else if (type !== 'callback' && type !== 'cancel' && type !== 'unsubscribe') {
      // An id another page had: an answer goes by its id alone, to the last
      // that asked under it.
      if (this.#pending.get(id) !== page) this.#forget(id);
      this.#pending.set(id, page);
    }
    if (type === 'subscribe') page.feeds.add(id);
    else if (type === 'call') page.calls.add(id);
  }

  // An id is answered, or over: nobody waits under it.
  #forget(id) {
    const page = this.#pending.get(id);
    if (page === undefined) return;
    this.#pending.delete(id);
    page.calls.delete(id);
    page.feeds.delete(id);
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
    this.#log.debug({ event: 'proxy.choked', pages: this.#pages.size });
  }

  // The answer to a page's pacing ping (its port's write): given once what
  // the page posted before the ping has gone up — behind the same wait as
  // its packets and its chunks, so a page is not answered a megabyte at a
  // time while this worker is still connecting — and, while the socket is
  // full, once that drained. Answered whatever became of the connection: a
  // page is told of a worker that cannot connect by the calls it refuses,
  // not by a writer parked for good.
  async #ack(page) {
    // Beside a router nothing of a page's may be for the server at all.
    if (this.#local === null || this.#isUploading(page)) {
      try {
        await this.#upstream();
      } catch {
        // Nothing to wait for: the page goes on, into packets that are refused.
      }
    }
    if (this.#choked) return void (page.isWaiting = true);
    page.post(PACE_PONG);
  }

  #isUploading(page) {
    for (const owner of this.#uploads.values()) if (owner === page) return true;
    return false;
  }

  // The socket drained, or is gone: every page that waited for it goes on.
  #unchoke() {
    this.#choked = false;
    for (const page of this.#pages.values()) {
      if (!page.isWaiting) continue;
      page.isWaiting = false;
      page.post(PACE_PONG);
    }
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
  async #upload(data, page) {
    const view = viewOf(data);
    const id = view === null ? null : chunkDecode(view).id;
    if (id !== null && this.#local !== null && this.#local.chunk(id, view, page)) return;
    if (id === null || this.#uploads.get(id) !== page) throw new ProtocolError('Invalid JSON packet');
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
  #refuse(data, page, error) {
    const parsed = parsePacket(data);
    const status = statusIn(error);
    const code = status ?? 503;
    // What wRPC says of itself is a page's to read. Anything else is the
    // worker's own failure — a function of the application's that threw —
    // and its text stays in the worker's log, as a server keeps a 500's.
    const isOwn = status !== undefined || (typeof error?.code === 'string' && error.code.startsWith('ALX_ERR_'));
    const message = isOwn && typeof error.message === 'string' ? error.message : UNSENT;
    if (isOwn) this.#line('proxy.refused', { code });
    else this.#log.error({ event: 'proxy.refused', code, err: error });
    // Every call of a batch is a call that could not be forwarded.
    for (const packet of Array.isArray(parsed) ? parsed : [parsed]) {
      if (!packet || typeof packet.id !== 'string') continue;
      const { id, type } = packet;
      const isUpload = type === 'stream' && !packet.status && this.#uploads.get(id) === page;
      if (isUpload) this.#uploads.delete(id);
      const isFeed = type === 'subscribe';
      if (type !== 'call' && !isFeed && !(isUpload && this.#hearing.delete(id))) continue;
      page.post(JSON.stringify({ type: isFeed ? 'end' : 'callback', id, error: { message, code } }));
    }
  }

  // A page's word on a server stream it reads: how far the stream may be
  // sent. Remembered per page, and what goes up is the least of what the
  // pages reading it said (Limits). Only of a stream this page holds, and
  // only a limit: the rest is a page's mistake, and nobody's packet.
  async #limit({ id, limit }, page) {
    const holders = this.#downloads.get(id);
    if (holders === undefined || !holders.has(page) || !isLimit(limit)) return;
    const said = this.#limits.note(id, page, limit);
    await this.#upstream();
    // Nothing of what was forgotten meanwhile: the stream ended, or its last
    // reader left.
    this.#limits.say(id, said);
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
  #parted(id, page) {
    const holders = this.#downloads.get(id);
    if (holders === undefined || !holders.has(page) || !this.#limits.hasOther(id, page)) return false;
    holders.delete(page);
    this.#limits.part(id, page);
    page.post(JSON.stringify({ type: 'stream', id, status: 'terminate' }));
    if (this.#isLive()) this.#limits.say(id);
    return true;
  }

  // A packet of a connection that is shared: true for one that is the pages'
  // alone, false for the client's own — an event is both. The streams it
  // names go first, to whoever is told of them by it (#holds).
  #take(data, packet) {
    const { type, id, name } = packet;
    if (type === 'stream') return this.#takeStream(data, packet);
    if (type !== 'event') {
      const page = this.#pending.get(id);
      if (page !== undefined) this.#name(data, packet, [page]);
      // Nobody's: the answer to a call that was taken back.
      else this.#name(data, packet, this.#link.holds(id) ? null : []);
      if (page === undefined) return false;
      this.#proxyPacket(data, packet);
      return true;
    }
    // The client's own where its code listens, or answers; the pages' else.
    const isAsk = typeof id === 'string' && id !== '';
    const isOwn = this.#pages.size === 0 || (isAsk ? this.#link.responds(name) : this.#link.hears(name));
    if (this.#holds.size > 0) this.#name(data, packet, isOwn ? null : Array.from(this.#pages.values()));
    if (isAsk && isOwn) return false;
    this.#proxyPacket(data, packet);
    // An event nobody listens to here is the pages' alone: handed to the
    // client as well, it was its 'unhandled-event' for what a page had heard.
    return isAsk || !isOwn;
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
    const page = this.#pending.get(id);
    if (status === 'limit') {
      if (!this.#uploads.has(id)) return false;
      this.#proxyStream(data, packet, page);
      return true;
    }
    const isHeld = this.#holds.has(id);
    if (!isHeld && !this.#downloads.has(id)) {
      if (status || (page === undefined && this.#link.holds(id))) return false;
      if (this.#isFull(packet)) return true;
      if (page === undefined) this.#holds.open(id, data, packet);
      else this.#announce(data, packet, new Set([page]));
      return true;
    }
    // Announced twice: the stream is the one it was.
    if (!status) return true;
    if (isHeld) this.#holds.push(id, data, packet);
    else this.#proxyStream(data, packet, page);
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
      if (typeof id === 'string' && id !== '' && this.#pages.size > 1) {
        if (this.#asks.size >= MAX_ASKS) {
          this.#asks.delete(this.#asks.keys().next().value);
          this.#line('proxy.ask.evicted', { max: MAX_ASKS });
        }
        this.#asks.set(id, { name: parsed.name, waiting: new Set(this.#pages.values()), isAnswered: false });
      }
      return void this.#broadcast(data, parsed);
    }
    const page = this.#pending.get(id);
    if (type === 'stream') return void this.#proxyStream(data, parsed, page);
    // Anything with an id nobody waits for — the callback of a page that
    // left, the data of a feed it unsubscribed — is nobody's, and used to go
    // to every page.
    if (!page) return;
    if (this.#local !== null && this.#local.expects(id)) page.post(JSON.stringify(this.#local.merged(parsed)));
    else this.#post(page, data, parsed);
    // `end` is a subscription's terminal packet, so it releases its slot the
    // same way a callback does — otherwise every subscription a page opens
    // pins a port reference in the worker for the life of the connection.
    if (type === 'callback' || type === 'end') this.#forget(id);
  }

  // A server stream's packet. Its announcement is where its chunks will
  // follow: the page that waited on the id, or — a server-opened stream is
  // for whichever page picks it up, its callback carried the id — every
  // page there is. Its end goes where the stream went.
  #proxyStream(data, parsed, page) {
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
      const holders = this.#downloads.get(id) ?? (page ? [page] : null);
      this.#downloads.delete(id);
      this.#askers.delete(id);
      this.#limits.forget(id);
      if (holders !== null) for (const each of holders) this.#post(each, data, parsed);
      if (page && (status === 'end' || status === 'terminate')) this.#forget(id);
      return;
    }
    if (!this.#isFull(parsed)) this.#announce(data, parsed, new Set(page ? [page] : this.#pages.values()));
  }

  // Capped, as a page caps what its server opens on it: every stream the
  // server announces and does not end is an entry here, and the server
  // alone decides how many — two hundred thousand of them were 48 MiB in
  // the worker, each posted to every page. Past the cap an announcement
  // is handed to nobody, and a sender that asked to hear is answered as a
  // page would answer it.
  #isFull({ id, cancel }) {
    if (this.#downloads.size + this.#holds.size < this.#maxStreams) return false;
    this.#line('proxy.stream.capacity', { id: shown(id), code: 429, max: this.#maxStreams });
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
    for (const page of holders) page.post(message);
  }

  // One message to one page. `parsed` is the packet `data` carries when it
  // is a frame: a page that reads no frames is posted the packet's JSON —
  // what a revision-1 server would have sent it.
  #post(page, data, parsed) {
    // An uplink that negotiated a packet codec reads and writes its own
    // wire; a page is posted the packet as JSON — or as an attachments frame
    // where it holds bytes and the page reads frames: a port speaks JSON.
    // So is an answer out of a batch a shared client took apart (no `data`).
    if (parsed !== null && (data === null || (this.#connection?.codec ?? null) !== null)) {
      const packet = this.#whole(parsed);
      const frames = page.isModern && hasBytes(packet);
      return void page.post(frames ? encodeAttachments(packet) : JSON.stringify(packet));
    }
    const framed = typeof data !== 'string' && parsed !== null && !page.isModern;
    page.post(framed ? JSON.stringify(parsed) : data);
  }

  // A packet with its payload in place: a client with preParsing hooks reads
  // it apart from the rest (raw.js), and a page's own hooks are its own.
  #whole(packet) {
    const field = PAYLOADS[packet.type];
    if (this.#link === null || field === undefined || packet.error) return packet;
    return { ...packet, [field]: this.#link.payloadOf(packet, field) };
  }

  #broadcast(data, parsed = null) {
    for (const page of this.#pages.values()) this.#post(page, data, parsed);
  }
}

module.exports = { WrpcClientProxy };
