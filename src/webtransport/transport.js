'use strict';

// The server-side transport of a WebTransport client: ServerWsTransport —
// the same outbound half a WebSocket gets, over a WtSocket — plus the one
// thing the socket needs that a WebSocket never did: to see a stream packet
// BEFORE it is serialized, so a binary stream's end or termination can
// travel as its own WebTransport stream's FIN or RESET instead of as a
// packet on the control stream (streams.js). Registered under 'wt' in the
// ServerTransport table, which is how RpcServer.attachSocket picks it for a
// socket attached with `kind: 'wt'`.

const { ServerTransport } = require('../transport.js');

const ServerWsTransport = ServerTransport.transport.ws;

class ServerWtTransport extends ServerWsTransport {
  kind = 'wt';

  send(packet, code = 200, serialized = null) {
    const socket = this.connection;
    // Under a codec the mux is off on both ends (the client announced no
    // streams), and control() answers false without looking further.
    const hasMux = typeof socket.streamControl === 'function';
    if (packet.type === 'stream' && hasMux && socket.streamControl(packet)) return true;
    return super.send(packet, code, serialized);
  }
}

ServerTransport.transport.wt = ServerWtTransport;

module.exports = { ServerWtTransport };
