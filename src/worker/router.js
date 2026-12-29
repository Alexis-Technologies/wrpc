'use strict';

// @alexify/wrpc/worker/router — procedures that run in the worker a page is
// connected through: createRouterHost(router) is what WrpcClientProxy takes as
// `router`. A page calls them as it calls the server's, over the same port
// and the same client, and they answer whether there is a server or not.
//
// Trust: a page that reaches a worker is of the worker's origin, or was handed
// a port by one that is. That is not a user, and nothing here takes it for
// one: without `trust` there is no session, and only access 'public'
// procedures answer. `trust: 'port'` says that being a page of this worker is
// enough — every page then carries a frozen pseudo-session of its own. Who the
// user is, is a gate's to say (`auth`), from what a page's packets present.
//
// One file for both platforms, browser-budgeted.

const { ATTACH, RouterHost } = require('../rpc/host.js');
const { ServerTransport } = require('../rpc/server-transport.js');
const {
  buildMeta,
  DEFAULT_MAX_STREAMS,
  DEFAULT_MAX_STREAM_BUFFER,
  DEFAULT_STREAM_IDLE_TIMEOUT,
} = require('../rpc/client.js');
const { DEFAULT_META_MAX } = require('../rpc/meta.js');
const { parseTarget, sanitizeMeta } = require('../rpc/dispatcher.js');
const { defineRouter, procedure } = require('../rpc/router.js');
const { tracked, createEventLog } = require('../rpc/subscriptions.js');
const { NO_KEYS, checkKeys } = require('../options.js');
const { WRITE_HIGH_WATER_MARK, toKebab } = require('../utils.js');
const { ConfigError } = require('../errors.js');
const { PAGES } = require('../client/pages.js');

const TRUST = ['none', 'port'];
const GONE = Object.freeze({ message: 'The worker let go of this page', code: 503 });

// One page, as the host sees it: what is written is posted to its port. The
// proxy owns the port and reads it, and hands over what is this host's.
class PageTransport extends ServerTransport {
  kind = 'event';
  #post;
  #isClosed = false;
  // What was posted since the page last answered, and whether it was asked to.
  #posted = 0;
  #isAsked = false;
  // The host's client over this transport, once there is one.
  client = null;

  constructor(post, revision) {
    super('page');
    this.#post = post;
    this.connection = this;
    this.revision = revision;
    this.attachments = revision === 2;
  }

  // A port takes whatever it is posted and has no buffer to ask about, so the
  // page is asked, as the page asks the worker (client/event-transport.js): a
  // megabyte past its last answer a ping goes out, and its pong is the
  // 'drain'. Every client answers one, of any release. Without it a handler
  // that wrote a stream posted all of it before the page heard of its id.
  write(data) {
    if (this.#isClosed) return true;
    this.#post(data);
    this.#posted += data.length;
    if (this.#posted <= WRITE_HIGH_WATER_MARK) return true;
    if (!this.#isAsked) this.#post('{"type":"ping"}');
    this.#isAsked = true;
    return false;
  }

  answered() {
    if (!this.#isAsked) return;
    this.#isAsked = false;
    this.#posted = 0;
    void this.emit('drain');
  }

  // The port stays open: it is the page's way to the server as well. So the
  // page is told what will not be answered any more, where the end of a
  // connection says it.
  close() {
    if (this.#isClosed) return;
    if (this.client !== null) {
      for (const id of this.client.calls.keys()) this.send({ type: 'callback', id, error: GONE });
      for (const id of this.client.subscriptions.keys()) this.send({ type: 'end', id, error: GONE });
    }
    this.#isClosed = true;
    void this.emit('close');
  }
}

const plainOr = (value) => (value !== null && typeof value === 'object' && !Array.isArray(value) ? value : undefined);

// The headers a page declared of itself with its connect, as a handler reads
// a server's: string values under lower-case names, and within `limit` bytes
// — a port carries whatever structured clone does, and a megabyte under a
// name was kept for the life of the page. All of them or none: a bag that is
// too large is no bag, as a meta that is.
const declaredOf = (headers, limit) => {
  if (headers === undefined) return null;
  const bag = { __proto__: null };
  let size = 0;
  for (const key of Object.keys(headers)) {
    const value = headers[key];
    if (typeof value !== 'string') continue;
    const name = toKebab(key);
    if (name === '__proto__') continue;
    size += name.length + value.length;
    if (size > limit) return null;
    bag[name] = value;
  }
  return size === 0 ? null : bag;
};

// `trust: 'port'`: a session that says which page this is, and nothing more.
// `state` is what a per-call gate takes for the principal.
const sessionOf = ({ id }) => {
  const about = Object.freeze({ page: id });
  return Object.freeze({ token: id, data: about, state: about });
};

class WorkerRouterHost extends RouterHost {
  #trust;
  #metaMax;
  // What introspection says of this router, or null where it says nothing.
  #introspection = null;
  // What a page's streams may hold here, for the proxy: an upload waits in it
  // until a call names it, and waits within the same bounds.
  #holds;

  constructor(router, options) {
    // `codec` and `instanceId` are a RouterHost's and not a worker's: a port
    // carries structured data within one machine, and speaks JSON.
    const { trust = 'none', introspection = true, codec, instanceId, ...rest } = options;
    checkKeys({ codec, instanceId, router: rest.router }, NO_KEYS, 'createRouterHost: options');
    // The proxy answers `system/introspect` for this router and the server's
    // in one, so no unit of that name is merged in here. And a console unless
    // told otherwise, as a server has: a handler that threw was a 500 to the
    // page and not a line in the worker.
    const logger = rest.logger === undefined ? globalThis.console : rest.logger;
    super('createRouterHost', { ...rest, logger, router, introspection: false });
    if (!TRUST.includes(trust)) {
      throw new ConfigError(`createRouterHost: options.trust must be one of ${TRUST.join(', ')}`);
    }
    this.#trust = trust;
    this.#metaMax = rest.metaMaxBytes ?? DEFAULT_META_MAX;
    this.#holds = Object.freeze({
      maxStreamBuffer: rest.maxStreamBuffer ?? DEFAULT_MAX_STREAM_BUFFER,
      maxStreams: rest.maxStreams ?? DEFAULT_MAX_STREAMS,
      streamIdleTimeout: rest.streamIdleTimeout ?? DEFAULT_STREAM_IDLE_TIMEOUT,
    });
    const { access = true, ...shown } = plainOr(introspection) ?? { access: introspection };
    const isShown = access === 'session' ? trust !== 'none' : access !== false;
    if (isShown) this.#introspection = { schemas: shown.schemas !== false, snapshots: shown.snapshots === true };
  }

  get trust() {
    return this.#trust;
  }

  /** What the proxy asks: whose a packet is, what the router has, and a page's half of it. */
  get [PAGES]() {
    return {
      has: (type, target) => {
        const { unit, version, name } = parseTarget(target);
        if (type === 'event') return this.router.getEventHandler(unit, version, name) !== null;
        return this.router.getProcedure(unit, version, name) !== null;
      },
      introspect: (units) => (this.#introspection === null ? {} : this.router.introspect(units, this.#introspection)),
      open: (post, revision, about) => this.#openPage(post, revision, about),
      limits: this.#holds,
    };
  }

  #openPage(post, revision, { headers, meta } = {}) {
    const transport = new PageTransport(post, revision);
    const declared = declaredOf(plainOr(headers), this.#metaMax);
    const data = sanitizeMeta(plainOr(meta), this.#metaMax);
    const client = this[ATTACH](transport, {
      // Every header of a page is its own word, and `meta.declared` says so:
      // there is no request under a port for one to have come with.
      meta: buildMeta({
        headers: declared ?? undefined,
        data,
        declared: declared === null ? undefined : Object.freeze(Object.keys(declared)),
      }),
      sessionOf: this.#trust === 'port' ? sessionOf : null,
    });
    transport.client = client;
    return {
      // What was kept of what the page said: the proxy holds this from here
      // on, for the half it may have to make again, and lets go of the rest.
      about: { headers: declared ?? undefined, meta: data ?? undefined },
      packet: (text) => void transport.emit('packet', text),
      chunk: (view) => void transport.emit('chunk', view),
      pong: () => transport.answered(),
      // Whether `id` is something this page has open here.
      holds: (id) => client.calls.has(id) || client.subscriptions.has(id) || client.streams.has(id),
      // A page's `callback`, if it answers something said from here: an ask,
      // or a stream its reader let go of.
      answers: (packet) => client.settleAnswer(packet) || (Boolean(packet.error) && client.cancelStream(packet)),
      get isGone() {
        return client.gone;
      },
      close: () => transport.close(),
    };
  }
}

/**
 * The host of a router beside a worker's proxy, for its `router` option: a
 * value, so that a worker without procedures of its own downloads none of it.
 */
const createRouterHost = (router, options = {}) => new WorkerRouterHost(router, options);

module.exports = { defineRouter, procedure, tracked, createEventLog, createRouterHost };
