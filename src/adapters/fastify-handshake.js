'use strict';

// Handshakes through fastify's router: a WebSocket's upgrade and a
// WebTransport session's CONNECT pass the application's hooks — onRequest,
// preValidation, preHandler — like any request, which may refuse them, and
// leave the FastifyRequest every call of the connection reads behind
// `context.request`.
//
// The handshake has ONE address, `ws.path` or the base path (and `wt.path`
// for WebTransport, which its own server routes): an address beside it
// would be a way around the hooks of the route.
//
// Three ways in, one route:
// - a node server: its 'upgrade' is dispatched through `fastify.routing`,
//   as @fastify/websocket does — or left to that plugin where it is
//   registered, which routes every upgrade of the server itself;
// - fastify over uWebSockets.js: the engine waits for `admit`, which
//   injects a request of the upgrade's headers;
// - WebTransport: `attachSession` does the same, through `rpc.handshake`.

const { ServerResponse, STATUS_CODES } = require('node:http');
const { randomUUID } = require('node:crypto');

const { getPathname } = require('./common.js');
const { ConfigError, WrpcError } = require('../errors.js');

// An injected handshake names its ticket: a request of the same shape from
// the network names none that is known.
const TICKET_HEADER = 'x-wrpc-handshake';

const checkPath = (path, name) => {
  if (path === undefined) return undefined;
  if (typeof path === 'string' && path.startsWith('/')) return path;
  throw new ConfigError(`wrpcFastify: ${name} must be a string starting with '/'`);
};

const ROUTE_KEYS = [
  'onRequest',
  'preParsing',
  'preValidation',
  'preHandler',
  'onSend',
  'onResponse',
  'onError',
  'config',
];

// What the application adds to the handshake's route: hooks, a config.
const routeExtras = (value, transport) => {
  const extras = typeof value === 'function' ? value(transport) : value;
  if (extras === undefined || extras === null) return {};
  if (typeof extras !== 'object' || Array.isArray(extras)) {
    throw new ConfigError('wrpcFastify: handshake must be an object of route hooks, or a function that answers one');
  }
  const keys = Object.keys(extras);
  for (let i = 0; i < keys.length; i++) {
    if (!ROUTE_KEYS.includes(keys[i])) {
      throw new ConfigError(`wrpcFastify: unknown key handshake.${keys[i]} — it takes ${ROUTE_KEYS.join(', ')}`);
    }
  }
  return extras;
};

const upgradeRequired = (reply) =>
  reply.code(426).header('upgrade', 'websocket').send({ message: 'Upgrade Required', code: 426 });

class Handshakes {
  #fastify;
  #rpc;
  #path;
  #wtPath;
  #source = null;
  // raw request → its ticket: `{ transport, socket, head, headers, request }`
  #tickets = new WeakMap();
  // The tickets of injected handshakes, by the name their request carries.
  #injected = new Map();

  constructor(fastify, rpc, { ws = {}, wt = {}, handshake }) {
    this.#fastify = fastify;
    this.#rpc = rpc;
    this.#path = checkPath(ws.path, 'ws.path') ?? (rpc.basePath || '/');
    this.#wtPath = checkPath(wt.path, 'wt.path') ?? this.#path;
    // Which wire a handshake came by, for a route two of them share.
    const ticketOf = (raw) => this.#ticketOf(raw);
    fastify.decorateRequest('wrpc', {
      getter() {
        const ticket = ticketOf(this.raw);
        return ticket === undefined ? null : { transport: ticket.transport };
      },
    });
    this.#register(this.#path, routeExtras(handshake, 'ws'));
    if (this.#wtPath !== this.#path) this.#register(this.#wtPath, routeExtras(handshake, 'wt'));
    rpc.handshake = (info) => this.#inject('wt', this.#wtPath, info);
  }

  /** The address of the WebSocket handshake. */
  get path() {
    return this.#path;
  }

  #ticketOf(raw) {
    return this.#tickets.get(raw) ?? this.#injected.get(raw.headers[TICKET_HEADER]);
  }

  #register(url, extras) {
    const config = { ...extras.config, wrpc: true };
    const handler = (request, reply) => this.#handle(request, reply);
    // @fastify/websocket wraps the handler of every route registered after
    // it, and closes what is upgraded on one that is not its own.
    const unwrap = (route) => {
      if (route.config === config) route.handler = handler;
    };
    this.#fastify.addHook('onRoute', unwrap);
    this.#fastify.route({
      ...extras,
      method: 'GET',
      url,
      config,
      exposeHeadRoute: false,
      schema: { hide: true },
      handler,
    });
  }

  // The end of the route: every hook let the handshake through.
  #handle(request, reply) {
    const { raw } = request;
    const ticket = this.#ticketOf(raw);
    if (ticket === undefined) return void upgradeRequired(reply);
    if (!this.#rpc.acceptsRpc) return void reply.code(503).send({ message: 'Service Unavailable', code: 503 });
    ticket.request = request;
    this.#tickets.set(raw, ticket);
    // What the calls of the connection read: the headers as they were merged
    // for the hooks, the carrier tokens among them gone.
    request.headers = { 'sec-websocket-protocol': undefined, ...ticket.headers };
    if (ticket.socket === null) return void reply.code(204).send();
    reply.hijack();
    ticket.admitted = true;
    reply.raw.detachSocket(ticket.socket);
    raw.headers = ticket.observed;
    this.#source.handleUpgrade(raw, ticket.socket, ticket.head);
  }

  /** The FastifyRequest a connection was opened with. */
  requestOf(raw) {
    return this.#tickets.get(raw)?.request ?? null;
  }

  /** Dispatches the upgrades of a node server at this address to `source`. */
  listen(server, source) {
    this.#source = source;
    // In front of @fastify/websocket's own listener, which routes the
    // request it is handed: it has to find the headers merged by then.
    server.prependListener('upgrade', (raw, socket, head) => {
      if (getPathname(raw.url) !== this.#path) {
        // Another listener's, unless there is none: then nobody answers it.
        if (server.listenerCount('upgrade') === 1) this.#route(raw, socket);
        return;
      }
      const headers = this.#rpc.handshakeHeaders(raw.headers, raw.url);
      const ticket = { transport: 'ws', socket, head, headers, observed: raw.headers, request: null, admitted: false };
      this.#tickets.set(raw, ticket);
      raw.headers = headers;
      if (!this.#fastify.hasDecorator('websocketServer')) this.#route(raw, socket, ticket);
    });
  }

  // An upgrade as a request of fastify's: its hooks, its route — or its 404
  // — and a plain HTTP answer where none of them led to `#handle`.
  #route(raw, socket, ticket = null) {
    // Until the engine takes the socket over nobody else listens to it.
    const onError = () => void socket.destroy();
    socket.on('error', onError);
    const response = new ServerResponse(raw);
    response.shouldKeepAlive = false;
    response.assignSocket(socket);
    response.on('finish', () => {
      if (ticket === null || !ticket.admitted) socket.end();
    });
    this.#fastify.routing(raw, response);
  }

  /**
   * `admit` of an engine that upgrades behind a promise: null for a
   * handshake the hooks let through, or the answer they gave.
   */
  async admit(raw) {
    const { headers, url } = raw;
    const answer = await this.#inject('ws', this.#path, { headers, url, remoteAddress: raw.socket.remoteAddress });
    if (answer.hostRequest === undefined) return answer;
    this.#tickets.set(raw, { transport: 'ws', request: answer.hostRequest });
    return null;
  }

  // A handshake no node request stands for, run through the route as one:
  // `{ hostRequest }`, or `{ status, headers, body }` of whoever refused it.
  async #inject(transport, path, { headers, url, remoteAddress }) {
    const merged = this.#rpc.handshakeHeaders(headers, url);
    const name = randomUUID();
    const ticket = { transport, socket: null, headers: merged, request: null };
    this.#injected.set(name, ticket);
    const at = url.indexOf('?');
    try {
      const response = await this.#fastify.inject({
        method: 'GET',
        url: at < 0 ? path : path + url.slice(at),
        headers: { ...merged, [TICKET_HEADER]: name },
        remoteAddress: remoteAddress || undefined,
      });
      if (ticket.request !== null) return { hostRequest: ticket.request };
      const { statusCode: status, headers: answered, rawPayload: body } = response;
      return { status, reason: STATUS_CODES[status] ?? 'Refused', headers: answered, body };
    } catch (error) {
      // Its own failure — an application that is closing — refuses too.
      this.#rpc.log.error({ err: error, event: 'fastify.handshake', transport });
      throw new WrpcError('Handshake failed', { code: 503, cause: error });
    } finally {
      this.#injected.delete(name);
    }
  }
}

module.exports = { Handshakes };
