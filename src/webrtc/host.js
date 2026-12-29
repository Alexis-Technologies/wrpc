'use strict';

// The server half of a wrpc peer: a RouterHost (rpc/host.js) whose clients
// are the peers a link was made with, and what a link is worth as identity.
//
// Trust: a peer's procedures default to access 'session' like every wrpc
// procedure, and there is no session manager here. With `trust: 'link'`
// (the default) every attached client carries a frozen pseudo-session
// whose token is the peer id — a link only exists after signaling through
// a server that admitted both peers, plus the local accept() hook, so the
// link IS the authentication and handlers see `context.session.data.peer`.
// `trust: 'assertion'` is the same session, but attach() REQUIRES the
// peer's verified assertion claims (WrpcPeer checks the server-signed
// token against the link's DTLS certificate) and exposes them as
// `context.session.data.claims`: the server vouched, cryptographically,
// for exactly this endpoint. `trust: 'none'` leaves session null: only
// access 'public' procedures answer, and authorization is the
// application's, in hooks, from `context.meta.data.peer`.

const { ATTACH, RouterHost } = require('../rpc/host.js');
const { buildMeta } = require('../rpc/client.js');
const { isInboundTransport } = require('../rpc/server-transport.js');
const { ConfigError, ArgumentError } = require('../errors.js');

const TRUST = ['link', 'assertion', 'none'];

class PeerHost extends RouterHost {
  #trust;

  constructor(options = {}) {
    const { trust = 'link', ...rest } = options;
    super('PeerHost', rest);
    if (!TRUST.includes(trust)) throw new ConfigError(`PeerHost: options.trust must be one of ${TRUST.join(', ')}`);
    this.#trust = trust;
  }

  get trust() {
    return this.#trust;
  }

  /**
   * Attaches one peer: a persistent transport that announces inbound
   * traffic as 'packet' (text) and 'chunk' (bytes) events —
   * RtcPeerTransport, or anything shaped like it. `peer` is the remote id;
   * `room` and `data` are what the peer said about itself at signaling
   * time, `claims` what its verified assertion says — all frozen into the
   * client's meta (and, under trust 'link'/'assertion', its session data).
   * `peer`, `room` and `claims` are written OVER the roster data: nothing
   * a peer said about itself can shadow who it is or what the server signed.
   */
  attach(transport, { peer, room = null, data = null, claims = null } = {}) {
    if (typeof peer !== 'string' || peer.length === 0) {
      throw new ArgumentError('PeerHost.attach: peer must be a non-empty string');
    }
    if (claims !== null && (typeof claims !== 'object' || Array.isArray(claims))) {
      throw new ArgumentError('PeerHost.attach: claims must be an object');
    }
    if (this.#trust === 'assertion' && claims === null) {
      throw new ArgumentError("PeerHost.attach: trust 'assertion' requires the peer's verified claims");
    }
    // The roster data first — it is the peer's word — and the facts over it.
    // `delete`, not `claims: undefined`: the key must be absent when there
    // are none, whatever the roster data tried to put there.
    const plain = data !== null && typeof data === 'object' && !Array.isArray(data);
    const about = { __proto__: null, ...(plain ? data : {}), peer, room };
    if (claims === null) delete about.claims;
    else about.claims = Object.freeze({ ...claims });
    Object.freeze(about);
    // `state` is what a per-call gate takes for the principal: the link's
    // facts — the peer, the room, an assertion's claims.
    const session = this.#trust === 'none' ? null : Object.freeze({ token: peer, data: about, state: about });
    return this[ATTACH](transport, {
      meta: buildMeta({ data: about, remoteAddress: peer }),
      peer,
      sessionOf: session === null ? null : () => session,
    });
  }
}

module.exports = { isInboundTransport, PeerHost };
