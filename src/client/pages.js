'use strict';

// Where a WrpcClientProxy finds the pages' half of a router that runs beside
// it (createRouterHost in ../worker/router.js). A leaf of its own: the proxy knows the
// host by this name alone, and a worker that only relays carries no router.
const PAGES = Symbol('wrpc.worker.pages');

module.exports = { PAGES };
