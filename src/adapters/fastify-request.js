'use strict';

// `context.request` inside fastify: the FastifyRequest a call came with, so
// that what an application wrote for its routes — `fastify.authenticate`, a
// decorator, a request-scoped cache — runs on every call as it is.
//
// A request that carries one call IS that request: what a hook puts on it,
// the application's own onSend and onResponse hooks read. A connection — a
// WebSocket, a WebTransport session — and a batch carry many: each call
// gets an object of its own over the request that opened it, so
// `request.user` of one call is not another's, and what the handshake left
// there is what a call without its own reads.

const { eachHeader, onResponseOver } = require('./common.js');

/** A request as the core takes it, answered by `respond`. */
const callOf = (request, reply, respond) => ({
  method: request.method,
  url: request.url,
  headers: request.headers,
  body: null,
  raw: null,
  hostRequest: request,
  remoteAddress: request.ip,
  respond,
  // reply.raw, NOT request.raw: fastify closes the request stream as soon as
  // the body is consumed, which is before the handler runs — wiring eviction
  // to it destroyed every HTTP client at call start (rpc.clients was empty
  // mid-call and handlers saw a false abort). The response closes when it is
  // written or the peer disconnects, which is the signal the node shell uses
  // too.
  onAbort: (listener) => onResponseOver(reply.raw, listener),
});

/** What the core answered, through fastify's reply. */
const answerWith = (reply, { status, headers, body }) => {
  reply.code(status);
  eachHeader(headers ?? {}, (name, value) => {
    // fastify derives Content-Length from the payload (and a compression
    // plugin would invalidate a fixed one).
    if (name.toLowerCase() !== 'content-length') reply.header(name, value);
  });
  reply.send(body ?? '');
};

const isArgs = (args) => args !== null && typeof args === 'object';

// The parts of the request as the call has them: its args are where a hook
// may have replaced one. Nothing before they are parsed.
const partOf = (view, name, read) => {
  Object.defineProperty(view, name, {
    configurable: true,
    enumerable: true,
    get: read,
    set(value) {
      Object.defineProperty(view, name, { value, configurable: true, enumerable: true, writable: true });
    },
  });
};

/**
 * The request of one call. `shared`: other calls came with the same one.
 * `credential`: the call's own, which stands in for the `authorization` the
 * connection was opened with — a token a client renewed on a live socket is
 * the one its next call is checked by. `args()`: the call's, undefined
 * until they are parsed; `mapped`: they are `{ params, query, body }`.
 */
const viewRequest = (request, { shared, credential, args, mapped }) => {
  const view = shared ? Object.create(request) : request;
  if (typeof credential === 'string' && credential.length > 0) {
    // fastify's own setter: laid over what arrived, on this object alone.
    view.headers = { ...request.additionalHeaders, authorization: `Bearer ${credential}` };
  }
  if (!mapped) {
    partOf(view, 'body', args);
    return view;
  }
  const { params, query } = request;
  const read = (name, before) => () => {
    const known = args();
    if (known === undefined) return before;
    return isArgs(known) ? known[name] : undefined;
  };
  partOf(view, 'body', read('body', undefined));
  partOf(view, 'params', read('params', params));
  partOf(view, 'query', read('query', query));
  return view;
};

module.exports = { callOf, answerWith, viewRequest };
