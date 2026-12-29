'use strict';

// The worker-side proxy (Service Worker, SharedWorker or dedicated Worker):
// forwards packets between a page's WrpcClient and a worker-held
// connection. Shares nothing with WrpcClient beyond calling connect() —
// which is why it lives in its own module.

const { Emitter, jsonParse } = require('../utils.js');
const { WrpcClient, CALL_TIMEOUT, hasTelemetry, normalizeReconnect, viewOf } = require('./core.js');
const { isAttachmentsFrame, decodeAttachments, hasBytes, encodeAttachments } = require('../attachments.js');
const { chunkDecode } = require('../chunks.js');
const { MAX_STREAMS, isLimit, shown } = require('../streams.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { ConfigError, ArgumentError, ClosedError, ProtocolError, statusIn } = require('../errors.js');

// How long the page whose limit holds a server stream back may say nothing
// before the pages beside it stop waiting for it (#least), and how often the
// worker looks (#watchLimits). A reader that is taking chunks says its limit
// every ten seconds (PACE_REPEAT in streams.js): three of those missed is a
// page that is not there — and it is well inside the two sweeps a sender
// gives a receiver that went silent, which a minute was not.
const LIMIT_AGE = 30_000;
const LIMIT_TICK = 10_000;

// The answer to a page's pacing ping (#ack): it says `pace`, as the ping
// did. A page's heartbeat is answered at once with a pong that does not —
// and one of those arriving while this one is held back for a full socket
// was taken for it: the page's writers went on, and its heartbeat, robbed
// of its pong, closed a port that was alive.
const PACE_PONG = '{"type":"pong","pace":true}';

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
    this.#opening ??= this.#open().finally(() => {
      this.#opening = null;
    });
    return this.#opening;
  }

  async #open() {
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
    this.#connection.on('drain', () => this.#unchoke());
    this.#connection.on('close', () => {
      this.#unchoke();
      const error = { message: 'The worker lost its connection to the server', code: 503 };
      for (const entry of this.#pending) {
        const id = entry[0];
        if (this.#feeds.has(id)) entry[1].postMessage(JSON.stringify({ type: 'end', id, error }));
        else if (this.#calls.has(id)) entry[1].postMessage(JSON.stringify({ type: 'callback', id, error }));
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
      this.#forgetLimits();
    });
  }

  // A page is gone: its port, and everything it was waiting for. What is
  // still running upstream for it is stopped — its subscriptions
  // unsubscribed, its calls cancelled, its uploads terminated (the server
  // would wait for their bytes forever) — instead of running for the life
  // of the connection with nobody to hear the answer.
  #release(port) {
    if (!this.#ports.delete(port)) return;
    this.#waiting.delete(port);
    const connection = this.#connection;
    const live = connection !== null && connection.active;
    for (const entry of this.#pending) {
      if (entry[1] !== port) continue;
      const id = entry[0];
      this.#pending.delete(id);
      this.#calls.delete(id);
      const feed = this.#feeds.delete(id);
      const upload = this.#uploads.delete(id);
      if (!live) continue;
      if (upload) connection.send({ type: 'stream', id, status: 'terminate' });
      else if (feed) connection.send({ type: 'unsubscribe', id });
      else connection.send({ type: 'cancel', id });
    }
    for (const entry of this.#uploads) {
      if (entry[1] !== port) continue;
      this.#uploads.delete(entry[0]);
      this.#hearing.delete(entry[0]);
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

  // A server stream nobody holds any more is forgotten, and its sender told
  // — once, and only one that asked: the answer a page gives for a stream
  // its reader let go of, from the worker, for the pages that are gone.
  #drop(id) {
    this.#downloads.delete(id);
    this.#limits.delete(id);
    this.#holders.delete(id);
    if (this.#askers.delete(id)) this.#answer(id, 'Stream is no longer read', 499);
  }

  // The worker's own word on a server stream, said as a page says it: a
  // `callback` error on the stream's id.
  #answer(id, message, code) {
    const connection = this.#connection;
    if (connection === null || !connection.active) return;
    connection.send({ type: 'callback', id, error: { message, code } });
  }

  close() {
    this.#forgetLimits();
    if (!this.#connection) return;
    this.#connection.close();
    this.#connection = null;
  }

  #handleEvent(event) {
    const { type } = event.data;
    if (type === 'wrpc:connect') {
      const port = event.ports[0];
      if (!port) throw new ArgumentError('MessagePort not provided');
      this.#ports.add(port);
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
      // `pace`: a stream's limit is carried both ways from here (#limit,
      // #proxyStream), so the page may ask for one and say its own.
      return void port.postMessage('{"type":"pong","v":2,"pace":true}');
    }
    if (packet.type === 'pong') return;
    // A batch — the page's `batch: true` — is its calls in one frame: each
    // is this page's like a call sent alone, and the frame goes up whole.
    // And an event carries no id, by protocol: it is forwarded, answered by
    // nothing. Both used to stop at the id check below and vanish: a page's
    // sendEvent() never reached the server, and every batched call waited
    // out its callTimeout.
    if (Array.isArray(packet)) {
      await this.#upstream();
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
        this.#uploads.set(packet.id, port);
        if (packet.cancel === true) this.#hearing.add(packet.id);
      } else if (this.#uploads.get(packet.id) === port) {
        this.#uploads.delete(packet.id);
        this.#hearing.delete(packet.id);
      }
    }
    // A page's word that it no longer reads a server stream is that page's
    // alone while another one reads it (#parted): not the server's to hear.
    if (packet.type === 'callback' && packet.error && this.#parted(packet.id, port)) return;
    await this.#upstream();
    this.#track(packet, port);
    this.#forward(data, packet);
  }

  // Whose answer the packet's id is from now on.
  #track(packet, port) {
    const { id, type } = packet;
    // A stream's end is answered by nothing: the slot its announcement took
    // goes with it. Neither is a callback — the page's answer to an ask, or
    // its word that it no longer reads a server stream: a slot taken for
    // that id would send the stream's terminate to this page alone, when
    // the stream went to every page.
    if (type === 'stream' && packet.status) this.#pending.delete(id);
    else if (type !== 'callback') this.#pending.set(id, port);
    if (type === 'subscribe') this.#feeds.add(id);
    else if (type === 'call') this.#calls.add(id);
  }

  // What the page wrote goes upstream as it is: a frame stays a frame —
  // unless the server speaks revision 1 and reads none, where it leaves as
  // the JSON of the packet it carries.
  #forward(data, packet) {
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
    if (this.#connection.write(data) !== false || this.#choked) return;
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
    try {
      await this.#upstream();
    } catch {
      // Nothing to wait for: the page goes on, into packets that are refused.
    }
    if (this.#choked) return void this.#waiting.add(port);
    port.postMessage(PACE_PONG);
  }

  // The socket drained, or is gone: every page that waited for it goes on.
  #unchoke() {
    this.#choked = false;
    for (const port of this.#waiting) port.postMessage(PACE_PONG);
    this.#waiting.clear();
  }

  // The connection the pages' traffic goes up on, opened if it is not.
  async #upstream() {
    await this.open();
    if (!this.#connection || !this.#connection.active) {
      throw new ClosedError('Not connected to server');
    }
  }

  // Not a packet: a chunk of a stream this page announced goes up, behind
  // the same await as the packets around it; anything else is nobody's.
  async #upload(data, port) {
    const view = viewOf(data);
    if (view === null || this.#uploads.get(chunkDecode(view).id) !== port) {
      throw new ProtocolError('Invalid JSON packet');
    }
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
    if (type === 'event') return void this.#broadcast(data, parsed);
    const port = this.#pending.get(id);
    if (type === 'stream') return void this.#proxyStream(data, parsed, port);
    // Anything with an id nobody waits for — the callback of a page that
    // left, the data of a feed it unsubscribed — is nobody's, and used to go
    // to every page.
    if (!port) return;
    this.#post(port, data, parsed);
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
    // Capped, as a page caps what its server opens on it: every stream the
    // server announces and does not end is an entry here, and the server
    // alone decides how many — two hundred thousand of them were 48 MiB in
    // the worker, each posted to every page. Past the cap an announcement
    // is handed to nobody, and a sender that asked to hear is answered as a
    // page would answer it.
    if (this.#downloads.size >= MAX_STREAMS) {
      if (parsed.cancel === true) this.#answer(id, 'Too many open streams', 429);
      return;
    }
    const holders = new Set(port ? [port] : this.#ports);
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
    if (parsed !== null && this.#connection?.codec?.negotiated === true) {
      const frames = this.#modern.has(port) && hasBytes(parsed);
      return void port.postMessage(frames ? encodeAttachments(parsed) : JSON.stringify(parsed));
    }
    const framed = typeof data !== 'string' && parsed !== null && !this.#modern.has(port);
    port.postMessage(framed ? JSON.stringify(parsed) : data);
  }

  #broadcast(data, parsed = null) {
    for (const port of this.#ports) this.#post(port, data, parsed);
  }
}

module.exports = { WrpcClientProxy };
