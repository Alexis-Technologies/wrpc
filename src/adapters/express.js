'use strict';

const { RpcServer, rpcOptions } = require('../rpc/core.js');
const { createNodeEngine, isEngine } = require('../engine/index.js');
const {
  receiveBody,
  normalizeBody,
  nodeStream,
  getPathname,
  createUpgradeGate,
  shutdown,
  revisionProtocols,
  respondBodyError,
  MAX_BODY_SIZE,
} = require('./common.js');
const { ConfigError } = require('../errors.js');

// express (and bare node:http) adapter. Unlike the batteries-included
// Server, nothing here owns the listener — the app does:
//
//   const wrpc = createWrpc({ router });
//   app.use(wrpc.handler);
//   const httpServer = app.listen(8000);
//   httpServer.on('upgrade', wrpc.upgrade);
//
// Middleware semantics: a request outside basePath is passed to next()
// rather than answered with 404, so wrpc composes with the rest of the app
// instead of swallowing its routes.

const WRPC_KEYS = new Set(['rpc', 'engine', 'ws', 'maxBodySize']);

const createWrpc = (options = {}) => {
  const { cors = null, logger = globalThis.console, ws = {}, maxBodySize = MAX_BODY_SIZE } = options;
  const picked = rpcOptions({ ...options, cors, logger }, WRPC_KEYS, 'createWrpc: options');
  const rpc = options.rpc ?? new RpcServer(picked);
  const engine = options.engine ?? createNodeEngine(ws);
  if (!isEngine(engine)) {
    throw new ConfigError('createWrpc: options.engine does not implement the Engine contract');
  }
  if (engine.standalone) {
    throw new ConfigError(
      'createWrpc: a standalone engine (uWebSockets.js) owns its own network stack ' +
        'and cannot be driven from express middleware — use Server({ engine }) instead',
    );
  }

  // No `server`: this engine is driven by hand from the app's own 'upgrade'
  // listener (see `upgrade` below).
  const source = engine.attach({
    logger: rpc.log,
    ...ws,
    ...revisionProtocols(rpc, ws),
    verifyClient: createUpgradeGate({ rpc, cors, ws }),
  });
  source.on('connection', (socket, req) => {
    rpc.attachSocket(socket, {
      headers: req.headers,
      url: req.url ?? '',
      remoteAddress: req.socket?.remoteAddress ?? socket.remoteAddress,
    });
  });
  if (typeof source.handleUpgrade !== 'function') {
    engine.close(); // the attach above already claimed resources
    throw new ConfigError('createWrpc: the engine does not support manual upgrades (no handleUpgrade on its source)');
  }

  const handler = (req, res, next) => {
    // originalUrl survives express' mount-path rewriting; basePath alone
    // decides which paths belong to wrpc.
    const url = req.originalUrl ?? req.url ?? '/';
    if (rpc.matchPath(getPathname(url)) === null) return void next();

    const respond = ({ status, headers, body }) => {
      if (res.writableEnded) return;
      res.writeHead(status, headers);
      res.end(body);
    };

    const dispatch = (body) =>
      rpc.handleHttpCall({
        method: req.method,
        url,
        headers: req.headers,
        body,
        // req.ip honours express's own `trust proxy` setting, so behind a
        // configured proxy the SSE per-address cap counts real clients
        // instead of the balancer's one IP; without the setting it IS the
        // socket address, same as the fallback.
        remoteAddress: req.ip ?? req.socket?.remoteAddress,
        respond,
        stream: nodeStream(res),
        onAbort: (listener) => void res.on('close', listener),
      });

    // A body parser upstream (express.json()) already drained the stream;
    // without one, read it here.
    if (req.body !== undefined) return void dispatch(normalizeBody(req.body));
    receiveBody(req, maxBodySize).then(dispatch, (error) => respondBodyError(respond, error));
  };

  const upgrade = (req, socket, head) => {
    source.handleUpgrade(req, socket, head);
  };

  // `close({ drain })`: milliseconds calls in flight get to finish first —
  // what `Server#close` takes, and the same sequence (shutdown in common.js).
  const close = (closing = {}) => shutdown(rpc, engine, closing.drain ?? 0);

  return { rpc, engine, wsServer: source, handler, upgrade, close };
};

module.exports = { createWrpc };
