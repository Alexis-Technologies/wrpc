'use strict';

// The barrel the rest of the package (and the sse subpath) requires: the
// core and the transports a url's scheme picks, ws and http. Every other
// transport is a subpath's own: a page pays for it only where it imports it.

const { WrpcClient, WrpcError, SCHEMES, ClientTransport, isClientTransport, metaHeaders } = require('./client/core.js');
const { ClientWsTransport, ClientHttpTransport } = require('./client/transports.js');

Object.assign(SCHEMES, {
  ws: ClientWsTransport,
  wss: ClientWsTransport,
  http: ClientHttpTransport,
  https: ClientHttpTransport,
});
WrpcClient.initialize();

// The contract-first entry point. `connect<Api>(url)` is the same call as
// `WrpcClient.connect(url)` under a name that reads as a function, because
// that is what carries the type argument in `connect<Api>('wss://host')` —
// the whole typed-client story is the ONE place a user names their contract.
// A wrapper rather than a re-export of the static: the name of the thing a
// user calls should not depend on how the class happens to expose it.
const connect = (url, options) => WrpcClient.connect(url, options);

// ClientTransport is exported for transports that live in their own subpath
// (see src/sse/client.js); it is deliberately NOT re-exported from the
// package barrel, where the base class stays type-only.
module.exports = {
  WrpcClient,
  WrpcError,
  ClientTransport,
  isClientTransport,
  metaHeaders,
  ClientWsTransport,
  ClientHttpTransport,
  connect,
};
