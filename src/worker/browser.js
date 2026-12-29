'use strict';

// @alexify/wrpc/worker as a browser gets it (the `browser` condition): one
// connection for every tab. The worker — a SharedWorker or a ServiceWorker —
// runs WrpcClientProxy, which holds the connection; each page dials it
// through ClientEventTransport. In Node the subpath is these two and the
// threads of a server process (index.js).

// The connection of the proxy is a client's own: ws or http by its url.
require('../client.js');
const { WrpcClientProxy } = require('../client/proxy.js');
const { ClientEventTransport } = require('../client/event-transport.js');

module.exports = { WrpcClientProxy, ClientEventTransport };
