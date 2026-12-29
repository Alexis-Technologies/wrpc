'use strict';

// The Node barrel of @alexify/wrpc/wt: the client transport, which is all a
// browser bundle gets of this subpath (src/client/webtransport.js), and the
// server half of WebTransport — the session contract (port.js), the WrpcSocket shim
// over a session (socket.js), attachSession/acceptSessions to hand sessions
// to an RpcServer, and the adapters that read a host implementation's
// CONNECT request (fromFails for @fails-components/webtransport, fromQuico
// for quico). No implementation is required from here: Node has no
// WebTransport of its own, and the one an application runs is injected.

const { WtSocket, normalizeBackpressure, DEFAULT_HIGH_WATER_MARK, DEFAULT_LOW_WATER_MARK } = require('./socket.js');
const { createLoggerWriter } = require('../logging.js');
const { isWtSession, isWtStream, isWtDatagrams } = require('./port.js');
const { normalizeCompression } = require('../compression/index.js');
const { closeQuietly } = require('./channel.js');
const { ClientWtTransport } = require('../client/webtransport.js');
const { fromQuico } = require('./quico.js');
// Requiring it registers ServerTransport.transport.wt — what attachSocket
// picks for `kind: 'wt'`.
const { ServerWtTransport } = require('./transport.js');
const framing = require('./framing.js');
const { ConfigError, TransportError } = require('../errors.js');
const { normalizeWaterMarks } = require('../utils.js');

// How long a session may sit without opening its control stream before it
// is refused: a client that connected and never spoke.
const DEFAULT_ACCEPT_TIMEOUT = 10_000;
// Sessions acceptSessions may hold in their handshake at once; the next one
// is refused 503 rather than queued behind them.
const DEFAULT_MAX_PENDING = 256;

const refusals = {
  timeout: { closeCode: 408, reason: 'No control stream' },
  stopped: { closeCode: 1001, reason: 'Server is closing' },
  ended: { closeCode: 408, reason: 'No control stream' },
};

// The RpcServer behind whatever was handed over: a Server (its `rpc`), an
// RpcServer, or anything else with attachSocket — a PeerHost does not
// qualify, it has no socket path.
const rpcOf = (server) => {
  if (typeof server?.attachSocket === 'function') return server;
  if (typeof server?.rpc?.attachSocket === 'function') return server.rpc;
  throw new ConfigError('attachSession: a Server or RpcServer (something with attachSocket) is required');
};

// ONE deadline for the whole accept path — verify, the session's own
// `ready`, the first stream — and the acceptor's stop() as a second way to
// end it: `interruption` resolves 'timeout' or 'stopped', and `race`
// answers `{ value }` or `{ why }`. A session whose `ready` never settled
// used to hold attachSession forever, outside acceptTimeout.
const interruptible = (timeout, signal) => {
  let timer = null;
  let onAbort = null;
  const interruption = new Promise((resolve) => {
    timer = setTimeout(() => resolve('timeout'), timeout);
    timer.unref?.();
    if (signal) {
      onAbort = () => resolve('stopped');
      if (signal.aborted) onAbort();
      else signal.addEventListener('abort', onAbort, { once: true });
    }
  });
  const stopped = interruption.then((why) => ({ why }));
  return {
    race: (promise) => Promise.race([Promise.resolve(promise).then((value) => ({ value })), stopped]),
    interruption,
    clear: () => {
      clearTimeout(timer);
      if (onAbort) signal.removeEventListener('abort', onAbort);
    },
  };
};

// The first bidirectional stream the client opens is the control stream.
// Read with a reader released afterwards, so the incoming-streams stream
// stays usable for what comes next.
const firstStream = async (session, race) => {
  const reader = session.incomingBidirectionalStreams.getReader();
  try {
    const { value: result, why } = await race(reader.read());
    if (why) return { stream: null, why };
    return { stream: result.done ? null : result.value, why: result.done ? 'ended' : null };
  } finally {
    reader.releaseLock();
  }
};

const checkNonNegative = (value, name, label) => {
  if (value !== undefined && (!Number.isInteger(value) || value < 0)) {
    throw new ConfigError(`${label}: ${name} must be a non-negative integer (ms)`);
  }
};

const checkPositive = (value, name, label) => {
  if (value !== undefined && (!Number.isInteger(value) || value <= 0)) {
    throw new ConfigError(`${label}: ${name} must be a positive integer`);
  }
};

/**
 * Hands one WebTransport session to a server as a client: waits for its
 * control stream, wraps the session as a WrpcSocket and attaches it the way
 * a WebSocket is attached — sessions, declared headers, flow control and the
 * ServerWsTransport all apply. `headers`, `url` and `remoteAddress` are the
 * CONNECT request as the host implementation saw it (an adapter reads them
 * off the session: fromFails, fromQuico); `url` carries the `wrpc_h` /
 * `wrpc_meta` query a browser client declares its bags in.
 *
 * Resolves with the Client, or null when the session was refused — by
 * `verify` (closed 403) or for never opening a control stream within
 * `acceptTimeout` (closed 408; the deadline covers `verify` and the
 * session's own `ready` too), or because `signal` aborted meanwhile (closed
 * 1001 — what acceptSessions' stop() does). `idleTimeout` (off by default)
 * terminates a session that sends nothing for that long — see WtSocket.
 */
// Every per-session option that can be checked before a session exists.
// attachSession runs it before the handshake; acceptSessions once, at the
// call — it used to accept a bad option and then fail every session it
// attached, one by one (`Not connected` for each client, a TypeError in
// onError), with nothing at the call site.
const checkSessionOptions = (options, label) => {
  const { acceptTimeout = DEFAULT_ACCEPT_TIMEOUT, maxBackpressure, closeTimeout, idleTimeout, compression } = options;
  if (!Number.isInteger(acceptTimeout) || acceptTimeout <= 0) {
    throw new ConfigError(`${label}: acceptTimeout must be a positive integer (ms)`);
  }
  normalizeBackpressure(maxBackpressure, label);
  normalizeWaterMarks(options.highWaterMark, options.lowWaterMark, label);
  checkNonNegative(closeTimeout, 'closeTimeout', label);
  checkNonNegative(idleTimeout, 'idleTimeout', label);
  checkPositive(options.maxHeldStreams, 'maxHeldStreams', label);
  checkPositive(options.holdTimeout, 'holdTimeout', label);
  normalizeCompression(compression, label);
};

const attachSession = async (server, session, options = {}) => {
  const rpc = rpcOf(server);
  if (!isWtSession(session)) {
    throw new ConfigError(
      'attachSession: a WebTransport session (incomingBidirectionalStreams, close, closed) is required',
    );
  }
  const {
    headers = {},
    url = '/',
    remoteAddress = '',
    verify = null,
    acceptTimeout = DEFAULT_ACCEPT_TIMEOUT,
    kind = 'wt',
    highWaterMark,
    lowWaterMark,
    maxBackpressure,
    maxMessage,
    idleTimeout,
    closeTimeout,
    compression,
    maxHeldStreams,
    holdTimeout,
    signal = null,
    logger = null,
  } = options;
  // Checked before the handshake, not after it by the socket.
  checkSessionOptions(options, 'attachSession');
  // One child per session, the peer bound: what a refusal here, and the
  // socket's own lines after attach, write to. The server's writer unless
  // the caller (acceptSessions, an application) hands one down.
  const log = createLoggerWriter(logger ?? rpc.log).child(
    typeof remoteAddress === 'string' && remoteAddress ? { component: 'wt', peer: remoteAddress } : { component: 'wt' },
  );
  const { race, clear } = interruptible(acceptTimeout, signal);
  const refuse = (why) => {
    log.warn({ event: 'wt.refused', status: refusals[why].closeCode, reason: why });
    closeQuietly(session, refusals[why]);
    return null;
  };
  let stream = null;
  // The request behind the session, where the server's host has one to show.
  let hostRequest = options.hostRequest ?? null;
  // A host whose RPC is switched off (`acceptRpc`) takes no session.
  if (rpc.acceptsRpc === false) {
    clear();
    log.debug({ event: 'wt.refused', status: 503, reason: 'off' });
    closeQuietly(session, { closeCode: 503, reason: 'Service Unavailable' });
    return null;
  }
  try {
    if (verify) {
      const { value, why } = await race(verify({ headers, url, remoteAddress, session }));
      if (why) return refuse(why);
      if (value === false) {
        log.warn({ event: 'wt.refused', status: 403, reason: 'verify' });
        closeQuietly(session, { closeCode: 403, reason: 'Forbidden' });
        return null;
      }
    }
    // The host's own hooks on the CONNECT, as they run on an upgrade.
    if (typeof rpc.handshake === 'function') {
      const { value, why } = await race(rpc.handshake({ headers, url, remoteAddress, kind }));
      if (why) return refuse(why);
      if (value.hostRequest === undefined) {
        log.warn({ event: 'wt.refused', status: value.status, reason: 'host' });
        closeQuietly(session, { closeCode: value.status, reason: value.reason });
        return null;
      }
      hostRequest = value.hostRequest;
    }
    if (session.ready) {
      const { why } = await race(session.ready);
      if (why) return refuse(why);
    }
    const first = await firstStream(session, race);
    if (first.why) return refuse(first.why);
    stream = first.stream;
  } finally {
    clear();
  }
  const socket = new WtSocket(session, stream, {
    remoteAddress,
    highWaterMark,
    lowWaterMark,
    maxBackpressure,
    maxMessage,
    idleTimeout,
    closeTimeout,
    compression,
    maxHeldStreams,
    holdTimeout,
    log,
    onCodecError: (codec, error) => rpc.compressionFailed?.('wt', 'encode', codec, error),
    frames: rpc.revision === 2,
    codecs: rpc.negotiatedCodec && rpc.revision === 2 ? rpc.negotiatedCodec.offers('wt') : null,
  });
  // A stream the peer opened for an id it never named, past the cap or
  // without announcing streams at all: cancelled unread, and a line here.
  socket.on('stream-refused', ({ reason, id }) => {
    log.warn({ event: 'wt.mux.refused', reason, id });
  });
  const client = rpc.attachSocket(socket, { headers, url, remoteAddress, kind, hostRequest });
  // Stopped while the handshake was finishing: the client is not kept.
  if (signal?.aborted) {
    client.close();
    return null;
  }
  return client;
};

// A ReadableStream or any (async) iterable of sessions, as one iterator
// that stop() can end from outside.
const iterate = (sessions) => {
  if (typeof sessions?.getReader === 'function') {
    const reader = sessions.getReader();
    return {
      next: () => reader.read(),
      // Stopping is best effort: a source that is already closed or errored
      // has nothing left to cancel.
      stop: () => reader.cancel().catch(() => {}),
    };
  }
  const iterator = sessions?.[Symbol.asyncIterator]?.() ?? sessions?.[Symbol.iterator]?.();
  if (!iterator) throw new ConfigError('acceptSessions: a ReadableStream or an iterable of sessions is required');
  return {
    next: () => iterator.next(),
    // Not awaited: an async generator suspended on an await it owns queues
    // the return() until that await settles, which may be never — the
    // source is the application's to end; stop() only stops attaching.
    stop: () => {
      Promise.resolve()
        .then(() => iterator.return?.())
        // A source whose return() throws is still a source this stopped reading.
        .catch(() => {});
      return Promise.resolve();
    },
  };
};

/**
 * Attaches every session a host hands out — a `sessionStream(path)` from
 * @fails-components/webtransport, or any async iterable. `meta(session)`
 * reads the CONNECT request off each (fromFails by default); the rest of
 * the options go to attachSession. Sessions are attached CONCURRENTLY —
 * one that opens no control stream waits out its acceptTimeout on its own,
 * not in front of the sessions behind it, so `onClient` may be called out
 * of arrival order — and at most `maxPending` (256) of them at once: the
 * next one is refused 503 rather than queued. Returns `{ stop, done }`:
 * stop() ends the loop — cancelling a ReadableStream, asking an iterator to
 * return — and closes what is still handshaking (1001); `done` settles once
 * the source has yielded its last session (at once for a stream; an
 * iterator blocked on its own await, when that settles) and every pending
 * attach has ended.
 */
const acceptSessions = (server, sessions, options = {}) => {
  const rpc = rpcOf(server);
  const {
    meta = fromFails,
    onError = null,
    onClient = null,
    logger = null,
    maxPending = DEFAULT_MAX_PENDING,
    ...rest
  } = options;
  if (!Number.isInteger(maxPending) || maxPending <= 0) {
    throw new ConfigError('acceptSessions: maxPending must be a positive integer');
  }
  checkSessionOptions(rest, 'acceptSessions');
  // `onError` defaulted to null, so a session that failed to attach — a
  // verify that threw, a source that died — was dropped without a trace:
  // the one failure mode of a WebTransport server that nothing above could
  // observe. The default is now the server's own writer (borrowed through
  // `rpc.log`, which exists for exactly this), and an explicit `onError`
  // still wins, since a caller that handles the error wants to decide.
  const log = createLoggerWriter(logger ?? rpc.log).child({ component: 'wt' });
  const tell =
    onError ??
    ((error, session) => {
      log.error({ err: error, event: session === null ? 'wt.source' : 'wt.attach' });
    });
  // The caller's `onError` may throw itself — `session.close()` on the null
  // a failed source is reported with is the easy way. That is a line, not a
  // rejection of `done` nobody awaited (it is documented as always
  // resolving) and not the end of a session's own error path.
  const report = (error, session) => {
    try {
      tell(error, session);
    } catch (thrown) {
      log.error({ err: thrown, event: 'wt.onError' });
    }
  };
  const source = iterate(sessions);
  const controller = new AbortController();
  const pending = new Set();
  let stopped = false;
  let saturated = false;
  const attachOne = async (session) => {
    try {
      const observed = await meta(session);
      const client = await attachSession(rpc, session, {
        logger: log,
        ...rest,
        ...observed,
        signal: controller.signal,
      });
      if (client && onClient) onClient(client, session);
    } catch (error) {
      closeQuietly(session, { closeCode: 500, reason: 'Internal error' });
      report(error, session);
    }
  };
  // `done` always resolves: a source that throws ends the loop through
  // onError, never as a rejection nobody awaited.
  const done = (async () => {
    for (;;) {
      let next = null;
      try {
        next = await source.next();
      } catch (error) {
        if (!stopped) report(error, null);
        break;
      }
      const { value: session, done: finished } = next;
      if (finished || stopped) break;
      if (pending.size >= maxPending) {
        // Refused now, not queued behind sessions still in their handshake
        // — and said once per episode, not once per refused session.
        closeQuietly(session, { closeCode: 503, reason: 'Busy' });
        if (!saturated) {
          saturated = true;
          log.warn({ event: 'wt.accept.saturated', pending: pending.size, maxPending });
        }
        continue;
      }
      saturated = false;
      const task = attachOne(session);
      pending.add(task);
      void task.then(() => pending.delete(task));
    }
    await Promise.all(pending);
  })();
  return {
    stop() {
      stopped = true;
      controller.abort();
      return source.stop();
    },
    done,
  };
};

// A session's `peerAddress`, a 'host:port' string or an `{ address }`, as
// the host alone.
const addressOf = (address) => {
  if (typeof address === 'string') return address.replace(/:\d+$/, '');
  return typeof address?.address === 'string' ? address.address : '';
};

/**
 * The CONNECT request off a @fails-components/webtransport session: its
 * `header` carries the HTTP/3 pseudo-headers and the real ones; `:path`
 * keeps the query. Pseudo-headers are dropped from the bag the server sees
 * (`origin` and friends stay), the way an upgrade request's are.
 */
const fromFails = (session) => {
  const header = session?.header ?? {};
  const headers = {};
  const names = Object.keys(header);
  for (let i = 0; i < names.length; i++) {
    const name = names[i];
    if (name.charCodeAt(0) === 58) continue; // ':'
    const value = header[name];
    if (value !== undefined && value !== null) headers[name.toLowerCase()] = `${value}`;
  }
  const remoteAddress = addressOf(session?.peerAddress);
  return { headers, url: typeof header[':path'] === 'string' ? header[':path'] : '/', remoteAddress };
};

/**
 * The request callback an @fails-components/webtransport server needs
 * (`h3.setRequestCallback(failsRequestCallback)`): its `sessionStream(path)`
 * matches the request path literally, query included, and a wrpc client
 * declares its headers in the query — so the session is routed by pathname,
 * while `header[':path']` keeps the query for fromFails() to read.
 */
const failsRequestCallback = async (args) => {
  const target = args.header?.[':path'] ?? '/';
  const at = target.indexOf('?');
  // `status` is what accepts the request; the header is left as received,
  // so the session's `header[':path']` keeps the query.
  return { ...args, path: at === -1 ? target : target.slice(0, at), status: 200 };
};

module.exports = {
  ClientWtTransport,
  attachSession,
  acceptSessions,
  fromFails,
  failsRequestCallback,
  fromQuico,
  WtSocket,
  ServerWtTransport,
  isWtSession,
  isWtStream,
  isWtDatagrams,
  DEFAULT_ACCEPT_TIMEOUT,
  DEFAULT_MAX_PENDING,
  DEFAULT_HIGH_WATER_MARK,
  DEFAULT_LOW_WATER_MARK,
  TransportError,
  ...framing,
};
