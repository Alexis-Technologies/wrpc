'use strict';

const { Emitter } = require('./utils.js');
const { chunkEncode } = require('./chunks.js');
const { ArgumentError, WrpcError } = require('./errors.js');

const PUSH_EVENT = Symbol('push');
const PULL_EVENT = Symbol('pull');
const DEFAULT_HIGH_WATER_MARK = 32;
// How many chunks may wait for room in a readable nobody said otherwise of
// (maxWaiting): what a stream whose feeder does not wait for push() comes to
// before it fails — a thousand chunks behind its reader.
const MAX_WAITING = 1000;
// What writeAll() writes at a time: what a browser's blob.stream() hands the
// Blob uploader, and under every carrier's message limit.
const CHUNK_SIZE = 64 * 1024;
// How far the head of a readable's queue runs before what is left is moved
// down to the front of its array (see pull()).
const COMPACT_AT = 1024;
// What a queued chunk costs to hold besides its bytes: the views over it and
// its slot. Measured at about 200 bytes a chunk on a server — a million
// one-byte chunks grew the heap by 201 MiB — and counted with a margin, so
// that a cap on what streams hold (heldBytes) is a cap on memory, not on
// payload: 0.95 MiB of one-byte chunks used to pass under a 1 MiB cap.
const CHUNK_COST = 256;
// How long a stream may go without a reader and without a byte before it is
// failed and forgotten (sweepStreams), on both ends, unless an option says
// otherwise.
const STREAM_IDLE_TIMEOUT = 30_000;
// How long a stream this end sends may stand at ONE limit of its receiver's
// before it is stopped (sweepWritables), on both ends, unless an option says
// otherwise: a receiver that repeats a limit is alive (stalled), and one
// that repeats the same limit for good holds its sender — a producer, and
// whatever it keeps open — for as long as it likes.
const STREAM_HOLD_TIMEOUT = 300_000;
// What a receiver lets one connection hold of its peer's streams, on both
// ends, unless an option says otherwise: how many are open at once — each
// holds a readable, and what was sent into it, until somebody reads it, and
// the peer alone decides how many it opens — and the bytes of them that no
// reader has taken yet (overCap). 64 MiB: room for an upload that runs ahead
// of the call that reads it, and the same order as what the WebSocket engine
// already lets one connection buffer for a message (`maxBuffer`, 100 MiB).
const MAX_STREAMS = 256;
const MAX_STREAM_BUFFER = 64 * 1024 * 1024;
// How far past what its reader has taken a stream may be sent, where its
// receiver says so (windowOf): this to start with, and for as long as its
// reader does not ask for more by how it reads (PACE_FAST).
const MAX_WINDOW = 2 * 1024 * 1024;
// A window is a round trip's worth at most: a stream told two megabytes
// moves two megabytes for every answer it waits for — 20 MiB/s over a link
// of 100 ms that carried 200, its reader idle between words. So a window
// follows its reader: doubled at a word that comes within PACE_FAST of the
// last one from a reader that had run dry — half a window in under a second
// is a reader waiting for its sender — up to MAX_REACH and to what the
// connection has left (roomOf); halved, down to MAX_WINDOW, at one that took
// longer than PACE_SLOW. A window is then a second or two of what the
// stream carries, and a slow link stays where it started: a dry queue
// alone says nothing there — it is always dry. 168 MiB/s over that link
// with it, 110 at a round trip of 200 ms where it was 12
// (bench/stream-rtt.js).
const PACE_FAST = 1000;
const PACE_SLOW = 4000;
const MAX_REACH = 2 ** 30;
// How long a receiver whose reader is taking chunks may go without saying
// its limit again: what keeps a sender's deadline (stalled) from firing on a
// reader that is slow and alive.
const PACE_REPEAT = 10_000;

// The writables waiting to hear of their transport — that it closed, that
// it drained — by transport, behind ONE listener on it for each. Each
// writable used to add its own: the eleventh upload in flight on a client
// printed a MaxListenersExceededWarning (a client is an Emitter of ten), and
// every listener added was compared with all the others first — for 'close'
// from the start, and for 'drain' as soon as a client's transport began to
// answer false. The listener is there while a writable waits and no longer:
// a transport outlives its streams — a client's for every reconnect — and is
// left as it was found.
const hubs = { close: new WeakMap(), drain: new WeakMap() };

// A stream's name as a message may carry it. The name is the SENDER's: a
// megabyte of it, with a line break in the middle, was a megabyte in the
// receiver's error log with a line of the sender's own writing in it. A
// message takes sixty-four characters of it, and nothing that starts a line.
const shown = (name) => {
  const text = `${name}`;
  return (text.length > 64 ? `${text.slice(0, 64)}…` : text).replace(/\p{Cc}|\u2028|\u2029/gu, ' ');
};

const noop = () => {};

// What a stream announces to whoever watches it ('end', 'close', 'drain'): a
// listener that throws is told to the stream's 'error' listeners when there
// are any — a stream has no logger — and never fails the stream it watched,
// nor becomes an unhandled rejection of it.
const announce = (stream, name) => {
  stream.emit(name).catch((error) => {
    if (stream.listenerCount('error') > 0) stream.emit('error', error).catch(noop);
  });
};
// A sink's `name`, heard once — or its 'close', for a sink that went away
// while it was waited on and will never say the other. With once() and
// off(), which a node Writable and a WrpcWritable both have: finalize() used
// to wait with waitEvent(), which neither has, so a sink that answered false
// — a file on a slow disk — ended the pipe at its first full buffer with a
// TypeError, a part of the upload stored and the rest dropped.
const heard = (sink, name) =>
  new Promise((resolve) => {
    const done = () => {
      sink.off(name, done);
      sink.off('close', done);
      resolve();
    };
    sink.once(name, done);
    if (name !== 'close') sink.once('close', done);
  });
// `waiter` is told, once, when `transport` next announces `name`. The hub
// is forgotten BEFORE its waiters are told: one that is told of a drain may
// write, be answered false and wait again — in a hub of its own.
const awaitEvent = (transport, name, waiter) => {
  const waiters = hubs[name];
  let hub = waiters.get(transport);
  if (hub === undefined) {
    const waiting = new Set();
    const listener = () => {
      waiters.delete(transport);
      transport.off?.(name, listener);
      // A copy: each of them lets go of its own entry as it is told.
      const told = Array.from(waiting);
      for (let i = 0; i < told.length; i++) told[i]();
    };
    hub = { waiting, listener };
    waiters.set(transport, hub);
    transport.on(name, listener);
  }
  hub.waiting.add(waiter);
  return hub;
};
// A writable that finished is not waiting any more; the last one out takes
// the listener with it.
const forgetEvent = (transport, name, hub, waiter) => {
  if (!hub.waiting.delete(waiter) || hub.waiting.size > 0 || hubs[name].get(transport) !== hub) return;
  hubs[name].delete(transport);
  transport.off?.(name, hub.listener);
};

// What a set of readables holds for readers that have not taken it: the
// bytes sent into them and not read yet, and what each queued chunk costs
// to keep (CHUNK_COST) — whether a stream has a reader or not. Whatever the
// peer sends arrives, so what a stream's reader is behind by counts like an
// unread stream's.
//
// Summed when asked, over a connection's open streams (`maxStreams` of them
// at most): one addition per open stream, taken only for a chunk of a stream
// nobody reads or one whose reader is behind (overCap). For whoever feeds
// readables over a carrier it cannot pause — a server over uWebSockets.js or
// `attach`, a client; where the carrier can, the count is kept in step
// (ledgerOf).
const heldBytes = (streams) => {
  let bytes = 0;
  for (const stream of streams.values()) {
    if (!stream.streaming) continue;
    bytes += stream.bytesReceived - stream.bytesRead + stream.queued * CHUNK_COST;
  }
  return bytes;
};

// What the streams of ONE connection have in their queues, where its carrier
// can pause — kept in step by the readables themselves (their `ledger`):
// `readers` for the streams somebody reads, `unread` for the rest, each
// chunk with what it costs to hold (CHUNK_COST), and `waiting` — the
// streams with a chunk that waits for the CONNECTION to have room.
//
// A stream that had a reader used not to be counted at all there — "paced,
// not held" — and it took its backlog out of the count with it: eight
// uploads of 900 KiB, each sent ahead of a call that took one chunk of it,
// were 6.25 MiB on a connection whose cap was one, and nothing was refused.
// What a connection could hold was `maxStreams` times its cap.
//
// A count, not a sum: it is asked for every chunk of a stream being read,
// where the sum was an addition per open stream — and a reader that takes a
// chunk has to say so anyway, to whoever waits for the room it made. A
// chunk pushed and read costs the same with it or without, 5.0 M a second
// against 4.4 (bench/stream-window.js), and a chunk of a stream nobody reads
// is admitted at 47 M a second with 256 streams open, where the sum was 1.7
// (bench/stream-buffer.js).
//
// `owner` is whose connection it is: its `maxStreamBuffer` is read each
// time, since it is the owner's to change.
const ledgerOf = (owner) => ({ owner, readers: 0, unread: 0, waiting: new Set() });

// Whether the connection holds more than it may take another chunk on top
// of, for a stream being read: its readers more than half of what it may
// hold — the half a window shares out where the carrier cannot pause
// (roomOf), so that what is read slowly leaves room for what is sent ahead of
// its reader — or all of its streams more than the whole.
const crowded = (ledger) => {
  const cap = ledger.owner.maxStreamBuffer;
  return ledger.readers > cap / 2 || ledger.readers + ledger.unread > cap;
};

// Room was made — a reader took a chunk, a stream ended — so the chunks that
// wait for the connection look again: whichever stream's reader it was.
const relieve = (ledger) => {
  const { waiting } = ledger;
  if (waiting.size === 0 || crowded(ledger)) return;
  // A copy: each of them leaves the set as it is let in.
  const woken = Array.from(waiting);
  for (let i = 0; i < woken.length; i++) woken[i].emit(PULL_EVENT);
};

// Why `stream` may not take one more chunk of `length` bytes under `cap` —
// the message it fails with (413) — or null when it may. The one rule for
// every feeder of readables: a server's dispatcher, a client.
//
// Asked for a chunk of a stream nobody reads (every one of them is kept),
// and, where the carrier cannot pause, of one whose reader is behind by
// more than its mark — in chunks OR in bytes (behind). The mark used to
// count chunks alone, and the size of a chunk is the peer's: eight streams
// with slow readers held 2048 MiB under a cap of 64, in 33 chunks of 8 MiB
// each, and nothing was refused. A reader that keeps up costs nothing here:
// the sum is not taken — 53 million a second whether 1 or 256 streams are
// open. The sum is an addition per open stream: 48 million a second for a
// chunk of the one stream nobody reads, 1.6 million with 256 of them
// (bench/stream-buffer.js) — the cost of a peer that opened every stream it
// may and read none. Where the carrier CAN pause there is no sum: a chunk
// of a stream being read waits for the connection there (ledgerOf), which
// is asked of every chunk, so the count is kept in step and read here.
//
// The mark is not counted against the cap on purpose, where the carrier
// cannot pause: a sender that asked for a limit is told one only once its
// stream has a reader, and what it sent meanwhile — a megabyte of its
// transport's own buffer, a round trip of its link — is here before the word
// reaches it. So such a connection may hold its cap and, of each stream
// being read, what is under the mark: two megabytes. Where it can pause, a
// connection holds its cap and a chunk for each stream being read: the one
// a reader with nothing queued is let have (WrpcReadable's #crowded).
const overCap = (streams, stream, length, cap, paced) => {
  const isUnread = !stream.consuming;
  if (!stream.streaming || cap === Infinity || !(isUnread || (!paced && stream.behind(length)))) return null;
  // Where the carrier can pause, what the connection's streams have queued
  // is counted as it comes and goes (ledgerOf) — every stream, read or not:
  // a stream nobody reads yet is refused once all of them, with this chunk,
  // pass the cap.
  const { ledger } = stream;
  const held = ledger ? ledger.readers + ledger.unread : heldBytes(streams);
  if (held + length + CHUNK_COST <= cap) return null;
  if (isUnread) return 'Too many bytes in streams nobody reads yet';
  return `Stream ${stream.label} is too far ahead of its reader`;
};

// Ends what nobody came to read: a stream that has had no reader and no
// byte since the last sweep. An upload whose call was refused before its
// handler read it, a download no page asked for, a stream its sender
// announced and left — each held its bytes, and its slot, for as long as the
// connection lived; enough of them and the connection's next upload was
// refused for room they were never going to give back.
//
// And one its reader left: a stream whose sender is held to a limit and
// whose reader has taken nothing of what waited for it since the last sweep
// (idle). The sender is waiting for room that reader will not make — where
// it used to run ahead into a 413, which at least ended the wait.
//
// The stream FAILS (408): what it held is let go of, and its sender is told
// to stop — unless it arrived whole, when there is nothing left to stop.
// Then the sweep reads it, as the reader that comes for a stream nobody came
// for: a failed stream is kept until a reader has been told why, and it is
// that wait — the one its sender's `end` is parked in — that forgets the
// stream. One whose sender has not ended it yet stays, failed and empty,
// until it does: what is still on its way is dropped, not answered.
const sweepStreams = (streams) => {
  for (const stream of streams.values()) {
    if (!stream.idle()) continue;
    if (stream.streaming) {
      if (stream.bytesReceived === stream.size) stream.onCancel = null;
      const what = stream.consuming ? 'was left unread by its reader' : 'was never read';
      stream.fail(`Stream ${stream.label} ${what}`, 408);
    }
    if (stream.error !== null) void stream.read();
  }
};

// How far past what its reader has taken one of `count` open streams of a
// connection may be sent at most: an equal share of half of what the
// connection may hold in streams (`cap`) — forty slow uploads at two
// megabytes each were eighty — and MAX_WINDOW at most, one piece of
// writeAll() at least, in whole bytes (a limit that is no integer is one its
// sender ignores).
const windowOf = (cap, count) => Math.max(CHUNK_SIZE, Math.floor(Math.min(MAX_WINDOW, cap / (2 * count))));

// How far past what its reader has taken `stream` may be sent now: its
// share (windowOf), and no more than is left of half the cap once what the
// connection's other streams were promised is taken off it. A share alone is
// the share of the streams open WHEN it is said, and a limit never moves
// back: streams opened one after another were told two megabytes each, then
// a sixteenth, a seventeenth — 120 of them held 91 MiB under a cap of 64, and
// with chunks of 16 KiB the 44th sender, which had kept to its limit, was
// refused for the room the first sixteen had been given.
//
// A chunk at least, whatever is left: a limit that does not move is never
// said again by anything but its own reader, so a stream squeezed to nothing
// would stay there. What the connection may come to hold is therefore half
// the cap and a chunk for each of its streams — under the cap while it is
// `2 * count * CHUNK_SIZE` or more (32 MiB for 256 streams). And a stream
// that opens beside readers that stalled is given a chunk at a time until
// the sweep ends them (sweepStreams).
//
// The sum is an addition per open stream, taken when a limit is said —
// every half window — and not on every chunk (WrpcReadable's #pace).
//
// `reach` is how far the stream's own reader has taken its window
// (WrpcReadable's #pace): MAX_WINDOW unless it reads faster than that.
const roomOf = (streams, stream, cap, reach = MAX_WINDOW) => {
  let others = 0;
  for (const each of streams.values()) if (each !== stream) others += each.promised;
  const share = cap / (2 * Math.max(1, streams.size));
  return Math.max(CHUNK_SIZE, Math.floor(Math.min(reach, share, cap / 2 - others)));
};

// Whether a peer's word is a limit at all: a whole number of bytes. One
// check for whoever takes one — a writable, a worker routing a page's.
const isLimit = (value) => Number.isSafeInteger(value) && value >= 0;

// Has `stream` — one of `streams`, the readables of a connection that may
// hold `cap` bytes of them — tell its sender how far it may send (onPace),
// through `send`. The one wiring for every feeder of readables over a
// carrier it cannot pause: a server's dispatcher, a client.
const paceReader = (streams, stream, cap, send) => {
  stream.window = (reach) => roomOf(streams, stream, cap, reach);
  stream.onPace = (limit) => void send({ type: 'stream', id: stream.id, status: 'limit', limit });
};

// Ends what its receiver holds back and says nothing about: a stream this
// end sends, stopped at its limit for two sweeps with no word (stalled). Its
// receiver's own sweep answers a reader that stopped reading sooner — one
// ask, where this takes two — so this is for a receiver that went away
// without the connection saying so: a page that left behind a worker, a
// peer whose program hangs. Contained: the terminate goes out through a
// transport, and a tick has nobody to throw to.
//
// And what its receiver holds at ONE limit for longer than `hold`
// (`streamHoldTimeout`): a word that repeats a limit says a reader is there,
// not that it reads — twenty downloads stood for good behind a receiver
// that took no byte and said `limit: 0` again each time it was due.
//
// Answers the ids of the streams it stopped, or null: their receiver's own
// word on one may still be on its way, and whoever routes it is to know.
const sweepWritables = (writables, hold = Infinity) => {
  let stopped = null;
  for (const stream of writables.values()) {
    if (!stream.stalled(hold)) continue;
    const why = stream.stuck > hold ? 'held at one limit by its receiver' : 'held back by a receiver that went silent';
    (stopped ??= []).push(stream.id);
    try {
      stream.cancel(new WrpcError(`Stream ${shown(stream.name)} was ${why}`, { code: 408 }), 'stalled');
    } catch {
      // The transport is gone: its close ends the stream.
    }
  }
  return stopped;
};

class WrpcReadable extends Emitter {
  #consuming = false;
  // What waits for the reader, read from `#head`: the chunks before it were
  // taken. A cursor, not `shift()` — how long this gets is the SENDER's
  // choice (a stream nobody reads yet keeps every chunk, and a megabyte a
  // byte at a time is a million of them), and past a few thousand elements
  // every `shift()` copies the rest: a million queued chunks read back that
  // way stalled the event loop for 350 seconds. 229 thousand chunks a second
  // against 36 million at 65,536 queued (bench/stream-queue.js).
  #chunks = [];
  #head = 0;
  // The bytes of the chunks in the queue: what a chunk that waits for room
  // is held to (#full) — not `bytesReceived - bytesRead`, which counts the
  // chunks that wait as well.
  #bytes = 0;
  // The chunks that wait for room, one behind another (#wait): the last of
  // them, as a promise settled once it is past its wait, and how many.
  #tail = null;
  #waiting = 0;
  // What `bytesReceived` read when idle() was last asked — and, for a
  // stream whose reader was behind then, what `bytesRead` did.
  #mark = -1;
  #read = -1;
  // The limit its sender was last told (onPace), when, and the window it was
  // told with — what says when the next word is due.
  #granted = 0;
  #saidAt = 0;
  #window = 0;
  // How far its window may reach (PACE_FAST), and whether its reader found
  // nothing waiting since the last word.
  #reach = MAX_WINDOW;
  #dry = false;
  streaming = true;
  status = 'active';
  bytesRead = 0;
  // What the sender put in so far, read or not: held against `size`.
  bytesReceived = 0;
  // Why the stream failed (see fail()): what its reader's iteration throws.
  error = null;
  // Who hears that the stream is over on this side before its sender ended
  // it: set by whoever feeds the stream and can reach its sender, called
  // once and dropped with the stream — with the error of a stream that
  // failed (`error` is set), or what its reader let go of it with
  // (terminate(): its reason, null when it gave none). A feeder that ends
  // the stream itself (the sender's own terminate, a connection that
  // closed) takes it off first.
  onCancel = null;
  // Who tells the sender how far it may send, where nothing else holds it
  // back (see #pace): set, with `window`, by whoever feeds the stream over a
  // carrier it cannot pause — for a sender that asked (`pace` on its
  // announcement) — and dropped with the stream. `window` answers how far
  // past what was read the sender may go (windowOf).
  onPace = null;
  window = null;
  // What its connection's streams have queued (ledgerOf): set by whoever
  // feeds the stream over a carrier it CAN pause, and kept in step here —
  // by what this stream queues, hands its reader and lets go of. A chunk
  // then waits for the connection as well as for its own queue (#crowded).
  ledger = null;
  highWaterMark = DEFAULT_HIGH_WATER_MARK;
  // How many chunks may wait for room at once (push): set by whoever feeds
  // the stream, by what a wait is worth there. Zero where nothing waits for
  // push() — a carrier that cannot pause, every client: the chunk is here
  // either way, so it is queued at once and what the stream holds is its
  // feeder's to cap (overCap). Infinity where the wait holds the sender
  // back — a socket paused while a chunk waits — and what can wait is what
  // the engine had read already. A readable nobody said anything of fails
  // past MAX_WAITING (checkStreamLimits).
  maxWaiting = MAX_WAITING;

  constructor(id, name, size, options = {}) {
    // Whoever waits on it — a close(), an end(), the one chunk at the head
    // of those that wait for room — is the stream's own: the Emitter's leak
    // warning would be a peer's to print.
    super({ maxListeners: Infinity });
    this.id = id;
    this.name = name;
    this.size = size;
    const { highWaterMark } = options;
    if (highWaterMark) this.highWaterMark = highWaterMark;
  }

  // Whether anybody reads it yet. Until then nothing below holds a chunk
  // back, so whoever feeds the stream bounds what it holds (the server's
  // `maxStreamBuffer`).
  get consuming() {
    return this.#consuming;
  }

  // What its sender was told it may send and its reader has not taken: what
  // the stream may come to hold, arrived or not. No more than its size —
  // a stream of a kilobyte told two megabytes holds a kilobyte — and nothing
  // for a stream that is over, or one no limit was said for (roomOf).
  get promised() {
    if (!this.streaming || this.#granted === 0) return 0;
    return Math.max(0, Math.min(this.#granted, this.size) - this.bytesRead);
  }

  // Whether nothing happened to it since this was last asked: no reader
  // came, no byte arrived. What a sweep asks of every stream it visits
  // (sweepStreams) — so a stream is idle for one whole interval at least
  // before it answers yes.
  //
  // A stream that HAS a reader answers yes too, where its sender is held to
  // a limit (onPace): its reader has had chunks waiting, and has taken none,
  // since this was last asked — and its sender is waiting for the room that
  // reader will not make. Elsewhere such a reader ends in the 413 of a
  // sender that runs ahead of it; a sender that keeps to its limit never
  // gets there.
  idle() {
    if (this.#consuming) {
      // Its sender is held: to a limit it was told, or by a socket that
      // stays paused while a chunk — any stream's — waits for the connection
      // to have room. Not by this stream's own mark alone: a reader that is
      // slow under what its connection may hold is nobody's to end.
      const { ledger } = this;
      const held = this.onPace !== null || (ledger !== null && ledger.waiting.size > 0);
      // Not all here yet — and a chunk that waits is counted as received.
      const partial = this.#waiting > 0 || this.bytesReceived < this.size;
      const behind = held && this.queued > 0 && partial;
      if (behind && this.#read === this.bytesRead) return true;
      this.#read = behind ? this.bytesRead : -1;
      return false;
    }
    if (this.#mark === this.bytesReceived) return true;
    this.#mark = this.bytesReceived;
    return false;
  }

  // Whether its reader is behind by more than the mark: more chunks wait for
  // it than the high-water mark, or more bytes than MAX_WINDOW — the mark's
  // own 32 chunks, at the size writeAll() sends them — with `coming` bytes
  // of a chunk on its way in. What overCap asks before it sums what the
  // connection holds; a chunk that waits for room is held to what is QUEUED
  // (#full).
  behind(coming = 0) {
    return this.queued > this.highWaterMark || this.bytesReceived - this.bytesRead + coming > MAX_WINDOW;
  }

  // Whether the queue is past the mark, so that a chunk waits for room. By
  // what the queue holds and nothing else: a rule that counted the chunk
  // itself, or the ones waiting beside it, gave every waiting chunk an
  // answer of its own — a chunk of 8 KiB was let in ahead of the 100 bytes
  // sent before it, and three chunks of 1.5 MiB each waited for good on a
  // queue their reader had emptied, each counting the other two.
  #full() {
    return this.queued > this.highWaterMark || this.#bytes > MAX_WINDOW;
  }

  // Whether a chunk waits for the CONNECTION: it holds more than it may
  // (crowded), and this stream's reader has something to take meanwhile. A
  // stream whose queue is empty takes its chunk whatever the connection
  // holds — its reader is waiting for exactly that chunk, and may be the
  // one who reads the others next: a wait for "any reader" stopped a
  // handler that took one chunk of a backlog of forty megabytes and went on
  // to read a second upload first.
  #crowded() {
    const { ledger } = this;
    return ledger !== null && this.queued > 0 && crowded(ledger);
  }

  // How many chunks wait for room (push).
  get waiting() {
    return this.#waiting;
  }

  // The name, as a message may carry it (shown).
  get label() {
    return shown(this.name);
  }

  // How many chunks wait for the reader.
  get queued() {
    return this.#chunks.length - this.#head;
  }

  // The chunks that wait, as an array of their own: a snapshot, built when
  // asked — what the stream holds is not reachable through it.
  get queue() {
    return this.#chunks.slice(this.#head);
  }

  // The high-water mark applies only once a consumer attached: before that
  // nobody emits PULL_EVENT, so blocking here would deadlock producers whose
  // consumer starts from a later packet on the same paused socket (the
  // upload-then-call wire pattern).
  //
  // A stream that is no longer streaming takes nothing: its reader let go
  // of it, or it failed, and the sender — who has not heard, or does not
  // care — goes on until its own `end`. Those chunks used to be queued, a
  // whole upload of them. And the announced size is a promise: the chunk
  // that breaks it fails the stream and rejects here, once, for whoever
  // feeds it to tell the sender.
  //
  // A chunk of no bytes is nothing to read and is not kept: it counted for
  // nothing against the size or against a cap, and each one took a slot —
  // a million and a half of them grew a server by 305 MiB.
  async push(data) {
    if (!this.streaming || data.length === 0) return;
    this.bytesReceived += data.length;
    if (this.bytesReceived > this.size) {
      throw this.fail(`Stream ${this.label} exceeds its announced size of ${this.size} bytes`);
    }
    // A chunk waits for room only where the wait holds its sender back — a
    // socket paused while it waits (maxWaiting). A sender told how far it
    // may send (onPace) is held by that word, and where nothing waits for
    // this push the chunk is here already: parked, it was one more towards
    // a failure by count — a download of 8 MiB from a 3.0.0 server, read a
    // chunk a turn, failed at its second megabyte.
    //
    // Room is chunks AND bytes (#full): the mark counts chunks, and how
    // large one is is the sender's choice — 32 of them at 16 MiB were half a
    // gigabyte a stream before the socket was paused once, and four slow
    // readers held 1024 MiB on a connection whose cap was 64.
    //
    // And a chunk never passes one that waits (`#tail`): it came later.
    const waits = this.maxWaiting > 0 && this.onPace === null && this.#consuming;
    if (waits && (this.#tail !== null || this.#full() || this.#crowded())) return this.#wait(data);
    return this.#take(data);
  }

  #take(data) {
    this.#chunks.push(data);
    this.#bytes += data.length;
    const { ledger } = this;
    if (ledger !== null) {
      if (this.#consuming) ledger.readers += data.length + CHUNK_COST;
      else ledger.unread += data.length + CHUNK_COST;
    }
    if (this.queued === 1) this.emit(PUSH_EVENT);
    return data;
  }

  // The first reader: from here on what the stream has queued is its
  // readers' — and is counted as theirs (ledgerOf).
  #attach() {
    this.#consuming = true;
    const { ledger } = this;
    if (ledger === null || !this.streaming) return;
    const held = this.#bytes + this.queued * CHUNK_COST;
    ledger.unread -= held;
    ledger.readers += held;
  }

  // The wait for room, in the order the chunks came: each behind the one
  // before it, and only the first of them listening for the reader. They
  // used to wait side by side, each on a listener of its own and — past ten
  // of them — each raising the mark for whoever came next: the chunk behind
  // the eleventh was queued at once, ahead of the eleven. A download read
  // slower than it was sent arrived whole and out of order (2.0.1, 3.0.0:
  // 4 MiB in chunks of 16 KiB, a turn a chunk — chunk 47 at position 36).
  async #wait(data) {
    this.checkStreamLimits();
    const before = this.#tail;
    let pass = null;
    const mine = new Promise((resolve) => void (pass = resolve));
    this.#tail = mine;
    this.#waiting++;
    if (before !== null) await before;
    const { ledger } = this;
    while (this.streaming) {
      // What it waits for says who may end the wait: its own reader alone,
      // or whoever makes room in the connection (relieve) — and the sweep,
      // which gives only that second wait a deadline (idle).
      const marked = this.#full();
      const pressed = !marked && this.#crowded();
      if (pressed) ledger.waiting.add(this);
      else if (ledger !== null) ledger.waiting.delete(this);
      if (!marked && !pressed) break;
      await this.waitEvent(PULL_EVENT);
    }
    if (ledger !== null) ledger.waiting.delete(this);
    if (this.#tail === mine) this.#tail = null;
    this.#waiting--;
    // In the queue BEFORE the chunk behind it is let go: that one is held to
    // what this one left of the room. A stream that ended meanwhile takes
    // nothing, and lets every chunk behind this one find that out in turn.
    const taken = this.streaming ? this.#take(data) : undefined;
    pass();
    return taken;
  }

  async finalize(writable) {
    const onError = () => this.terminate();
    writable.once('error', onError);
    for await (const chunk of this) {
      // A closed sink accepts nothing and will never emit 'drain'
      if (writable.closed) {
        await this.terminate();
        return void writable.off('error', onError);
      }
      const needDrain = !writable.write(chunk);
      if (needDrain && !writable.closed) await heard(writable, 'drain');
    }
    announce(this, 'end');
    writable.end();
    // A sink is waited to its 'close' — a file to its descriptor. Not one
    // that closed already, which will not say it again, and not a
    // WrpcWritable: it is done at its end(), and the 'close' it announces is
    // its transport's — a relay waited for the connection to go.
    const isDone = writable.closed || writable.destroyed || writable instanceof WrpcWritable;
    if (!isDone) await heard(writable, 'close');
    await this.close();
    writable.off('error', onError);
  }

  // A stream that failed takes its sink with it — the node way; the 'error'
  // a node sink then emits is heard by the listener finalize() left on it.
  // On the readable it is announced only to someone listening: a sender
  // that broke its announcement must not be able to make an unhandled
  // 'error' of it.
  pipe(writable) {
    this.finalize(writable).catch((error) => {
      if (error === this.error) {
        writable.destroy?.(error);
        if (this.listenerCount('error') === 0) return;
      }
      // An 'error' listener that throws has nowhere left to go.
      return this.emit('error', error).catch(noop);
    });
    return writable;
  }

  async toBlob(type = '') {
    const chunks = [];
    for await (const chunk of this) {
      chunks.push(chunk);
    }
    return new Blob(chunks, { type });
  }

  // The sender's `end`. Short of the announced size the stream FAILS — its
  // reader used to wait for the missing bytes for as long as the connection
  // lived — and this rejects, at once, for whoever feeds the stream to tell
  // the sender; otherwise it resolves as close() does.
  async end() {
    if (this.streaming && this.bytesReceived !== this.size) {
      throw this.fail(`Stream ${this.label} ended at ${this.bytesReceived} of ${this.size} bytes`);
    }
    await this.stop(false);
  }

  // Resolves once the reader has all of it: every announced byte — of an
  // empty stream, once it has a reader at all, so the stream is still there
  // when its reader comes for it — and of a failed one, once a reader came
  // to be told why. A terminated stream has nothing left to wait for.
  async close() {
    await this.stop(false);
  }

  // The reader's own end, now and quietly: its loop stops where it is,
  // with no error. Whoever feeds the stream tells its sender (onCancel) —
  // `message`, with `code` (499 unless given), is what the sender hears in
  // place of the plain "no longer read": a handler refusing an upload with
  // something its uploader can show. Only a string is a reason: terminate
  // is also handed over as a listener, and called with whatever that emits.
  // The reason is for the sender, whatever its code: `expose` lets a 5xx's
  // message reach it (tellSender in src/rpc/dispatcher.js).
  async terminate(message, code = 499) {
    this.#finish('terminated', typeof message === 'string' ? new WrpcError(message, { code, expose: true }) : null);
  }

  // Ends the stream for its reader with an error it can see: the iteration
  // throws it, toBlob() rejects with it, pipe() destroys its sink with it.
  // For a sender that did not keep its announcement; terminate() is the
  // quiet end — the reader stops where it is. Answers the error.
  fail(message, code = 400) {
    const error = new WrpcError(message, { code });
    if (this.streaming) {
      this.error = error;
      this.#finish('terminated');
    }
    return error;
  }

  // Forced, now; otherwise once the reader has all of it (see close()).
  async stop(force = false) {
    if (!force) {
      while (this.streaming ? !(this.#consuming && this.bytesRead === this.size) : this.error && !this.#consuming) {
        await this.waitEvent(PULL_EVENT);
      }
    }
    this.#finish(force ? 'terminated' : 'closed');
  }

  // Once: the first end decides the status. What is queued is let go of,
  // and whoever is parked — a reader, a chunk waiting for room, a close()
  // waiting for the last byte — wakes to find the stream over.
  #finish(status, reason = null) {
    if (!this.streaming) return;
    this.streaming = false;
    this.status = status;
    const { ledger } = this;
    if (ledger !== null) {
      // What it had queued is let go of: room for whoever waits (relieve).
      const held = this.#bytes + this.queued * CHUNK_COST;
      if (this.#consuming) ledger.readers -= held;
      else ledger.unread -= held;
    }
    this.#chunks.length = 0;
    this.#head = 0;
    this.#bytes = 0;
    const { onCancel } = this;
    this.onCancel = null;
    this.onPace = null;
    if (onCancel && status !== 'closed') onCancel(this.error ?? reason);
    this.emit(PUSH_EVENT, null);
    this.emit(PULL_EVENT);
    if (ledger !== null) relieve(ledger);
    // For whoever counts streams: it is over, `status` and `error` say how.
    announce(this, 'close');
  }

  async read() {
    if (this.queued > 0) return this.pull();
    // A reader with nothing to read is a reader all the same, and a close()
    // may be waiting for one: an empty stream's, a failed stream's.
    if (!this.#consuming) {
      this.#attach();
      this.emit(PULL_EVENT);
      this.#pace();
    }
    if (!this.streaming) return null;
    this.#dry = true;
    const finisher = await this.waitEvent(PUSH_EVENT);
    if (finisher === null) return null;
    return this.pull();
  }

  // The slot is let go of as it is read. The array is emptied when the head
  // reaches its end — what a stream that is being read does every few
  // chunks — and what is left is moved down once the head has passed half of
  // a long one, so a queue that never runs dry does not grow by what was
  // read.
  pull() {
    if (!this.#consuming) this.#attach();
    const chunks = this.#chunks;
    /* c8 ignore next -- read()/waitEvent(PUSH_EVENT) callers already guard against an empty queue */
    if (this.#head === chunks.length) return undefined;
    const data = chunks[this.#head];
    chunks[this.#head++] = null;
    if (this.#head === chunks.length) {
      chunks.length = 0;
      this.#head = 0;
    } else if (this.#head >= COMPACT_AT && this.#head * 2 >= chunks.length) {
      chunks.copyWithin(0, this.#head);
      chunks.length -= this.#head;
      this.#head = 0;
    }
    this.bytesRead += data.length;
    this.#bytes -= data.length;
    this.emit(PULL_EVENT);
    const { ledger } = this;
    if (ledger !== null) {
      ledger.readers -= data.length + CHUNK_COST;
      relieve(ledger);
    }
    this.#pace();
    return data;
  }

  // Tells the sender how far it may send (onPace): a window past what the
  // reader has taken — once a reader is there, then each time half a window
  // more was read, and again after PACE_REPEAT for a reader that takes
  // longer than that over half a window. Never before there is a reader:
  // the call that brings one may be sent after the upload, and a sender held
  // to a limit meanwhile would wait for a reader its own wait kept away —
  // such a stream is bounded by what nobody reads yet (overCap). Never less
  // than was said, and nothing once every byte is here.
  //
  // The word goes out through a transport that may be gone. A reader is not
  // failed for that: its stream ends with the connection.
  //
  // Asked on every chunk a reader takes — a subtraction, a comparison and
  // the clock: 4.7 M chunks a second pushed and read, with it or without
  // (bench/stream-window.js). Whether a word is due is told from the window
  // the last one was said with: the window itself is asked only then, since
  // whoever answers it sums over the connection's streams (roomOf).
  #pace() {
    const { onPace } = this;
    if (onPace === null || !this.streaming || this.bytesReceived === this.size) return;
    const now = Date.now();
    const left = this.#granted - this.bytesRead;
    const isRepeat = now - this.#saidAt >= PACE_REPEAT;
    if (this.#granted !== 0 && left * 2 > this.#window && !isRepeat) return;
    if (this.#granted !== 0) {
      const took = now - this.#saidAt;
      if (took < PACE_FAST && this.#dry) this.#reach = Math.min(this.#reach * 2, MAX_REACH);
      else if (took > PACE_SLOW) this.#reach = Math.max(MAX_WINDOW, this.#reach / 2);
    }
    this.#dry = false;
    const window = this.window(this.#reach);
    const limit = Math.max(this.bytesRead + window, this.#granted);
    // Kept even where the limit does not move — a window that shrank under
    // what was said: the stream is asked again once it has read down to
    // half of the new one, and says nothing meanwhile but its repeat.
    this.#window = window;
    if (limit === this.#granted && !isRepeat) return;
    this.#granted = limit;
    this.#saidAt = now;
    try {
      onPace(this.#granted);
    } catch {
      // Nobody to tell: the connection that closed ends the stream.
    }
  }

  // A stream as many chunks wait for as may (maxWaiting) FAILS, for the
  // chunk that would be one more: once — it throws for that chunk, and the
  // ones that wait wake to a stream that is over and are dropped, where
  // each used to throw an error of its own (87 answers to one upload). It
  // used to throw a plain error for the chunk alone — which push() had
  // already counted, so the `end` behind it found every announced byte
  // "received" and the reader waited for the dropped ones for as long as
  // the connection lived. Nothing of it where no limit was set on the wait
  // — a socket that is paused while a chunk waits: 20,000 chunks of a byte
  // each, 1,500 of them in one read of the socket, failed an upload whose
  // reader was a hundred bytes in.
  checkStreamLimits() {
    if (this.#waiting > 0 && this.#waiting >= this.maxWaiting) {
      throw this.fail(`Stream ${this.label} is too far ahead of its reader`, 413);
    }
  }

  waitEvent(event) {
    return new Promise((resolve) => this.once(event, resolve));
  }

  async *[Symbol.asyncIterator]() {
    for (;;) {
      const chunk = await this.read();
      if (!chunk) break;
      yield chunk;
    }
    if (this.error) throw this.error;
  }
}

class WrpcWritable extends Emitter {
  // The transport answered false and has not drained since: #onDrain waits
  // for it to.
  #congested = false;
  // A write was answered false and no 'drain' was announced since: one is
  // owed to whoever wrote (#release).
  #owed = false;
  // How far its receiver said the stream may be sent (pace) — nothing, until
  // it says — how far it has been, and whether that is as far as it may go.
  #limit = Infinity;
  #sent = 0;
  #held = false;
  // How many times stalled() found it held with no word from its receiver,
  // and since when it stands at the limit that holds it (stuck).
  #silent = 0;
  #stuckAt = 0;
  #closed = false;
  #ended = false;
  #onClose = null;
  #onDrain = null;
  // Where #onClose and #onDrain wait for the transport (awaitEvent).
  #closing = null;
  #draining = null;
  #registry;
  // Why the receiver ended the stream (see cancel()), or null: a transport
  // that closed gives no reason.
  error = null;

  // `registry`: where the transport's owner looks a stream up by id when
  // its receiver answers on that id (a client, a server-side Client). The
  // stream puts itself in and takes itself out — at its end, its terminate,
  // a cancel, the transport's close — so an owner that hands a Map over
  // keeps nothing past a stream's life. Without one nobody routes an answer
  // here, and cancel() is never called.
  //
  // What a stream is announced with is checked HERE, for both ends: a
  // server-side createStream() used to throw a plain Error for a size that
  // was none (and take a number for a name), a client's threw for nothing —
  // it announced whatever it was given and was closed by the server's 400 a
  // round trip later. A mistake in a program is told where it is made.
  constructor(id, name, size, transport, otel = null, registry = null) {
    if (typeof name !== 'string' || name === '') {
      throw new ArgumentError('createStream: name must be a non-empty string');
    }
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new ArgumentError('createStream: size must be a non-negative integer of bytes');
    }
    super();
    this.id = id;
    this.name = name;
    this.size = size;
    this.transport = transport;
    // Null on the client, where there is no server-side byte counter to
    // feed and the bytes would only cost the browser bundle. On the server
    // it is the writer, so `wrpc.server.stream.bytes` finally has a `send`
    // direction — the attribute existed from the start with exactly one
    // value ever recorded, which made it a lie.
    this.otel = otel;
    this.#registry = registry;
    registry?.set(id, this);
    // Armed HERE, not lazily inside the backpressure branch: a stream that
    // never happened to stall used to learn nothing when the transport
    // closed — `closed` stayed false and a producer loop kept writing into
    // the void. Now every writable notices the disconnect, backpressured
    // or not — and lets go of the transport once finished (#detach).
    if (typeof transport.on === 'function') {
      this.#onClose = () => {
        this.#onClose = null;
        this.#shut();
      };
      this.#closing = awaitEvent(transport, 'close', this.#onClose);
      this.#onDrain = () => {
        this.#congested = false;
        this.#draining = null;
        this.#release();
      };
    }
    try {
      this.init();
    } catch (error) {
      // Never announced, so no stream: a transport that refuses the
      // announcement — a client between two connections throws — used to
      // leave the writable in its owner's registry and on the transport's
      // close, for as long as the owner lived.
      this.#closed = true;
      registry?.delete(id);
      if (this.#onClose !== null) forgetEvent(transport, 'close', this.#closing, this.#onClose);
      throw error;
    }
  }

  get closed() {
    return this.#closed;
  }

  // Closed under its writer — by the transport, or by its receiver's word:
  // nothing more is taken, and a producer parked on 'drain' is let go.
  #shut() {
    if (this.#closed) return;
    this.#closed = true;
    // Under a writer that had not ended it: the transport went away.
    if (!this.#ended) this.otel?.recordStream('send', 'lost');
    this.#registry?.delete(this.id);
    if (this.#congested) {
      this.#congested = false;
      forgetEvent(this.transport, 'drain', this.#draining, this.#onDrain);
      this.#draining = null;
    }
    this.#held = false;
    this.#release();
    announce(this, 'close');
  }

  // The 'drain' a producer that was answered false waits for: announced
  // once, when nothing holds the stream back any more — its transport
  // drained AND its receiver made room — or the stream is over on this
  // side, closed or ended, and nothing will.
  #release() {
    if (!this.#owed || this.#congested || this.#held) return;
    this.#owed = false;
    this.#detach();
    announce(this, 'drain');
  }

  // The transport outlives its streams — a client's for every reconnect —
  // so a listener left on it per stream piled up for the connection's whole
  // life. Taken off once the stream is finished: ended, and no 'drain' still
  // owed to a producer, which only the close listener could release on a
  // transport that dies first.
  #detach() {
    if (!this.#ended || this.#owed || this.#onClose === null) return;
    forgetEvent(this.transport, 'close', this.#closing, this.#onClose);
    this.#onClose = null;
  }

  // `cancel`: this end listens for its receiver's word on the stream (see
  // cancel()), which only an owner that routes answers by id can deliver.
  // A receiver tells a sender that its READER let go only where it asked —
  // one that does not know the answer reports a callback nobody waited for.
  //
  // `pace`: this end keeps to the limit its receiver says (see pace()) —
  // asked for like `cancel`, by the same owner, and only over a transport
  // through which that word can come back (a worker's port says whether its
  // far end carries it: `pacing`).
  init() {
    const { id, name, size, transport } = this;
    // One shape or another, never one grown into the other.
    const type = 'stream';
    if (!this.#registry) return void transport.send({ type, id, name, size });
    if (transport.pacing === false) return void transport.send({ type, id, name, size, cancel: true });
    transport.send({ type, id, name, size, cancel: true, pace: true });
  }

  // Reports the transport's real acceptance: false means the socket buffer
  // is above its high-water mark — wait for this stream's 'drain' event.
  // A false return can also mean the transport closed: check `closed` (or
  // listen for 'close') — after it, no 'drain' will ever follow.
  // A transport without flow-control reporting (HTTP) always counts as
  // accepted; a worker's port answers for its far end (ClientEventTransport).
  // And false is also the answer at the limit a receiver said (pace): the
  // chunk went all the same, and 'drain' follows the next limit.
  write(data) {
    if (this.#closed || this.#ended) return false;
    const chunk = chunkEncode(this.id, data);
    this.otel?.recordStreamBytes('send', chunk.byteLength ?? chunk.length);
    const accepted = this.transport.write(chunk) !== false;
    this.#sent += data.length;
    // One listener on the transport for every stream it holds back
    // (awaitEvent), and one 'drain' here for however many writes it refused.
    if (!accepted && !this.#congested && this.#onDrain !== null) {
      this.#congested = true;
      this.#draining = awaitEvent(this.transport, 'drain', this.#onDrain);
    }
    // As far as its receiver said it may go. Not a stream whose every byte
    // went: nothing is left to hold back, and its writer is waiting to end
    // it — on a 'drain' no reader that let go of a whole stream would bring.
    const isHeld = this.#sent >= this.#limit && this.#sent < this.size;
    if (isHeld && !this.#held) this.#stuckAt = Date.now();
    this.#held = isHeld;
    if (accepted && !isHeld) return true;
    this.#owed = this.#congested || this.#held;
    return false;
  }

  // The receiver's word on how far the stream may be sent: up to byte
  // `limit` — handed over by the owner of the transport, which found the
  // stream by the id the word came on. A receiver that cannot pause its
  // carrier says it once it has a reader, and again as that reader takes
  // what was sent (WrpcReadable's onPace); until it does, nothing but the
  // transport holds the stream back. The limit only moves forward, and any
  // well-formed one is a word from a receiver that is there (stalled) —
  // behind a worker it may be the lowest of several pages', and no higher
  // than the last. Anything else of a peer's is not a limit.
  pace(limit) {
    if (this.#closed || this.#ended || !isLimit(limit)) return;
    this.#silent = 0;
    if (limit <= this.#limit && this.#limit !== Infinity) return;
    this.#limit = limit;
    this.#stuckAt = Date.now();
    if (!this.#held || this.#sent >= limit) return;
    this.#held = false;
    this.#release();
  }

  // Whether its receiver holds it back and has said nothing for two whole
  // intervals — true at the third ask in a row — or has held it at one limit
  // for longer than `hold` ms, whatever it said meanwhile (stuck). What a
  // sweep asks of every stream it sends (sweepWritables).
  stalled(hold = Infinity) {
    if (!this.#held) {
      this.#silent = 0;
      return false;
    }
    this.#silent++;
    return this.#silent > 2 || this.stuck > hold;
  }

  // How long it has stood at the limit that holds it, in ms: since it got
  // there, or since that limit last moved and left it held. Nothing while
  // nothing holds it.
  get stuck() {
    return this.#held ? Date.now() - this.#stuckAt : 0;
  }

  // Every byte of `data`, in pieces of `chunkSize`, each handed over when
  // the transport takes it — a write it did not accept is waited out on
  // 'drain'. The loop every application writing a buffer hand-rolled, or
  // did not: written whole, a payload is ONE message that nothing paces and
  // an engine's message limit refuses. Answers whether all of it went:
  // false once the transport closed, or the stream was ended or terminated
  // under it (where a hand-rolled loop waits for a 'drain' that never
  // comes). The end is the caller's — several buffers make one stream.
  //
  // What it is handed is checked, because what it did with anything else
  // was worse than throwing: an ArrayBuffer or a DataView has no `length`,
  // so nothing was written and the answer was `true`; a `chunkSize` of zero
  // never advanced, and wrote empty chunks until the process died.
  async writeAll(data, chunkSize = CHUNK_SIZE) {
    if (!(data instanceof Uint8Array)) throw new ArgumentError('writeAll: data must be a Uint8Array');
    if (!Number.isInteger(chunkSize) || chunkSize <= 0) {
      throw new ArgumentError('writeAll: chunkSize must be a positive integer of bytes');
    }
    for (let at = 0; at < data.length; at += chunkSize) {
      if (this.write(data.subarray(at, at + chunkSize))) continue;
      if (this.#closed || this.#ended) return false;
      await new Promise((resolve) => this.once('drain', resolve));
      if (this.#closed) return false;
    }
    return true;
  }

  // Idempotent, and a no-op on a dead transport: the peer that would have
  // read the status packet is gone.
  #finish(status, outcome = status === 'end' ? 'closed' : 'terminated', code = undefined) {
    if (this.#closed || this.#ended) return;
    this.#ended = true;
    this.otel?.recordStream('send', outcome, code);
    this.#registry?.delete(this.id);
    this.transport.send({ type: 'stream', id: this.id, status });
    // Out of the registry, so no limit reaches it any more: a producer its
    // receiver held back is let go here, to find the stream ended.
    this.#held = false;
    this.#release();
    this.#detach();
  }

  end() {
    this.#finish('end');
  }

  terminate() {
    this.#finish('terminate');
  }

  // The receiver's word that the stream is over on its side — it refused
  // the announcement, the stream failed there, or its reader let go of it —
  // handed over by the owner of the transport, which found the stream by
  // the id the answer came on. The writer stops: write() answers false and
  // writeAll() resolves false, `closed` is true and 'close' is announced,
  // as for a transport that went away — with `error` saying why, which a
  // lost connection never does. The terminate that goes out is what lets
  // the receiver forget the stream: it keeps a stream that is over until
  // its sender ends it, to drop what was still on its way. A stream its
  // writer already ended has nothing left to stop.
  //
  // `outcome` is what a host that counts streams hears of it: 'cancelled'
  // for a receiver's word, 'stalled' for a stream this end stopped itself
  // (sweepWritables) — the same call, and not the same event.
  cancel(error, outcome = 'cancelled') {
    if (this.#closed || this.#ended) return;
    this.error = error;
    this.#finish('terminate', outcome, error.code);
    this.#shut();
  }
}

module.exports = {
  CHUNK_COST,
  STREAM_IDLE_TIMEOUT,
  STREAM_HOLD_TIMEOUT,
  MAX_STREAMS,
  MAX_STREAM_BUFFER,
  shown,
  heldBytes,
  ledgerOf,
  overCap,
  sweepStreams,
  windowOf,
  roomOf,
  isLimit,
  paceReader,
  sweepWritables,
  WrpcReadable,
  WrpcWritable,
};
