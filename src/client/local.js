'use strict';

// A worker's proxy beside a router (WrpcClientProxy, its option `router`):
// what of a page's packets runs in the worker, and what goes on to the
// server. Decided procedure by procedure and BEFORE anything waits for a
// connection: what is the router's own never needs one.
//
// The router is known by its face alone (PAGES in ./pages.js) — `has`,
// `introspect`, `open` — so a worker that only relays carries none of it. The
// rest of the proxy is reached through a host the proxy hands over, as Holds
// and Limits are handed theirs: the packets that are the server's go back to
// it.
//
// Browser-budgeted.

const { viewOf } = require('./core.js');
const { Holds } = require('./holds.js');
const { MAX_STREAMS, shown } = require('../streams.js');
const { ClosedError } = require('../errors.js');

// What a page is told of everything it was waiting for on a connection that
// is gone.
const LOST = Object.freeze({ message: 'The worker lost its connection to the server', code: 503 });

// How long a page that asks what units there are waits for the server's word
// on ones this worker has itself: a server that cannot be reached must not
// hold up what runs without it.
const INTROSPECT_WAIT = 1000;
const INTROSPECT = 'system/introspect';

// What a page is told of a packet for a server that is not there.
const AWAY = 'Not connected to server';

// A promise held to `ms`: past them it rejects with a ClosedError of
// `message`, and its timer is gone with whichever of the two came first.
const within = async (pending, ms, message) => {
  let timer = null;
  const expired = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new ClosedError(message)), ms);
    timer.unref?.();
  });
  try {
    return await Promise.race([pending, expired]);
  } finally {
    clearTimeout(timer);
  }
};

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

class Local {
  #face;
  #host;
  // The uploads of the pages nobody was told of yet: a call names the stream
  // it takes, and only the call says whether it runs here or at the server.
  #uploading;
  #maxStreams = MAX_STREAMS;
  // What the router has of the units a page asked the server for, by the id
  // of the page's call.
  #merges = new Map();

  // `host`: `relay(data, packet, page)`, `upload(data, page)`, `limit(packet,
  // page)` and `send(data, packet, page)` for what is the server's;
  // `reads(id)` and `sends(id, page)` for whose a stream is; `checkId`,
  // `upstream`, `deny`, `refuse`, `whole`; `log`, and `line` for what is
  // said once and then quietly.
  constructor(face, host) {
    this.#face = face;
    this.#host = host;
    this.#uploading = new Holds((id, { message, code, isTold, owner }) => {
      host.line('proxy.stream.unclaimed', { id: shown(id), code });
      if (isTold) owner.post(JSON.stringify({ type: 'callback', id, error: { message, code } }));
    });
    // An upload that waits is held within what the router's host lets a
    // page's streams hold: it is the one that would have read it.
    const { limits } = face;
    if (limits === undefined) return;
    this.#uploading.bound(limits);
    this.#maxStreams = limits.maxStreams;
  }

  // Whether what a packet asks for is the router's own.
  isHere({ type, method, name }) {
    const target = type === 'event' ? name : method;
    if (type !== 'call' && type !== 'subscribe' && type !== 'event') return false;
    return typeof target === 'string' && this.#face.has(type, target);
  }

  isLoad({ type, id, method }) {
    return type === 'call' && method === INTROSPECT && Boolean(id);
  }

  // A page's half of the router; a new one for a page the host let go of.
  halfOf(page) {
    if (page.half === null || page.half.isGone) {
      page.half = this.#face.open((data) => page.post(data), page.isModern ? 2 : 1, page.about ?? undefined);
      // What the host kept of the page's word, where it says: the rest — a
      // port carries anything — is let go of.
      page.about = page.half.about ?? page.about;
    }
    return page.half;
  }

  // A packet of a page beside a router: run here, or sent on.
  async route(data, packet, page) {
    const { type, id } = packet;
    const half = this.halfOf(page);
    if (type === 'stream') return this.#routeStream(data, packet, page);
    if (this.isHere(packet)) {
      this.#nameUploads(data, packet, page, true);
      return void half.packet(viewOf(data) ?? data);
    }
    if (type === 'callback' && half.answers(packet)) return;
    if ((type === 'cancel' || type === 'unsubscribe') && half.holds(id)) return void half.packet(data);
    if (this.isLoad(packet)) return this.#introspect(data, packet, page);
    return this.relay(data, packet, page);
  }

  // What the server is to hear of a page, the uploads it names in front of it.
  relay(data, packet, page) {
    this.#nameUploads(data, packet, page, false);
    return this.#host.relay(data, packet, page);
  }

  // A chunk a page posted: of an upload that waits to be named, or of one
  // that runs here. False for one that is the server's, or nobody's.
  chunk(id, view, page) {
    if (this.#uploading.has(id)) {
      this.#uploading.push(id, view, null);
      return true;
    }
    if (page.half === null || !page.half.holds(id)) return false;
    page.half.chunk(view);
    return true;
  }

  // Whether an answer of the server's is to a page's load() of units the
  // router has some of.
  expects(id) {
    return this.#merges.has(id);
  }

  // The server's answer to a page's load() with what the router has of the
  // same units; any other answer as it is.
  merged(packet) {
    const merge = this.#merges.get(packet.id);
    if (merge === undefined) return packet;
    this.#merges.delete(packet.id);
    if (packet.error && !merge.isWhole) return packet;
    const theirs = packet.error ? {} : this.#host.whole(packet).result;
    if (packet.error) this.#host.log.debug({ event: 'proxy.introspect.partial', units: Object.keys(merge.local) });
    return { type: 'callback', id: packet.id, result: mergeUnits(theirs, merge.local) };
  }

  // A call of a page that is gone waits for no answer.
  forget(id) {
    this.#merges.delete(id);
  }

  // A page is gone: its half, and the uploads nobody will name any more.
  release(page) {
    page.half?.close();
    page.half = null;
    this.#uploading.drop(page);
  }

  // The connection is gone: no answer of the server's is on its way.
  lost() {
    this.#merges.clear();
  }

  // The end of the uploads that wait, told to whoever still writes one.
  close() {
    this.#uploading.close();
  }

  // The uploads that wait to be named.
  get uploading() {
    return this.#uploading;
  }

  // An upload waits until a packet names it; what a page says of a stream
  // goes where the stream came from.
  async #routeStream(data, packet, page) {
    const { id, status } = packet;
    const half = this.halfOf(page);
    if (status === 'limit') {
      if (this.#host.reads(id)) return this.#host.limit(packet, page);
      return void half.packet(data);
    }
    if (this.#uploading.has(id)) return void (status && this.#uploading.push(id, data, packet));
    // Of an upload that went up; the router knows what to make of the rest.
    if (status) return this.#host.sends(id, page) ? this.#host.relay(data, packet, page) : void half.packet(data);
    if (this.#uploading.size < this.#maxStreams) return void this.#uploading.open(id, data, packet, page);
    this.#host.deny(packet, page, 'Too many open streams', 429);
  }

  // Hands the uploads a page's packet names to whoever runs the packet, in
  // front of it.
  #nameUploads(data, packet, page, isHere) {
    if (this.#uploading.size === 0) return;
    const ids = this.#uploading.named(data, packet, page);
    if (ids === null) return;
    const half = this.halfOf(page);
    const host = this.#host;
    for (const id of ids) {
      for (const message of this.#uploading.take(id)) {
        const isChunk = message.packet === null;
        if (isHere && isChunk) half.chunk(message.data);
        else if (isHere) half.packet(message.data);
        else if (isChunk) host.upload(message.data, page).catch((error) => host.refuse(null, page, error));
        else {
          const sent = host.relay(message.data, message.packet, page);
          sent.catch((error) => host.refuse(message.packet, page, error));
        }
      }
    }
  }

  // What units there are, asked for by a page's load(): the router's own and
  // the server's in one answer (merged). Where the server has no word — it is
  // away, or it refuses — the router's stand alone, as long as they are all
  // the page asked for.
  async #introspect(data, packet, page) {
    const { id, args } = packet;
    // Anything but a list asks for all there is, as it does of a server.
    const units = Array.isArray(args) ? args : null;
    const local = this.#face.introspect(units);
    if (Object.keys(local).length === 0) return this.#host.relay(data, packet, page);
    let isWhole = units !== null;
    if (isWhole) for (const unit of units) if (local[unit] === undefined) isWhole = false;
    this.#host.checkId(id, page);
    this.#merges.set(id, { local, isWhole });
    try {
      const upstream = this.#host.upstream();
      await (isWhole ? within(upstream, INTROSPECT_WAIT, AWAY) : upstream);
    } catch (error) {
      if (!isWhole) {
        this.#merges.delete(id);
        throw error;
      }
      return void page.post(JSON.stringify(this.merged({ type: 'callback', id, error: LOST })));
    }
    if (page.isGone) return void this.#merges.delete(id);
    this.#host.send(data, packet, page);
  }
}

module.exports = { LOST, AWAY, within, Local };
