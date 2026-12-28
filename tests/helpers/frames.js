'use strict';

// What a server's socket was really sent, for the suites that check the wire
// and not only the answer: a client that quietly stopped compressing answers
// every call as it did. Not a *.test.js: node --test must not run helpers.

const { FRAME_MARK } = require('../../src/wire.js');

// An engine may hand over memory it takes back (uWebSockets.js does), so the
// bytes are copied; text arrives as a string or as its bytes.
const copyOf = (data) => Buffer.from(typeof data === 'string' ? data : new Uint8Array(data));

/**
 * Every frame the server's sockets receive from now on, and the server
 * Client each was attached as — through the one public seam every upgrade
 * goes through.
 */
const spyInbound = (server) => {
  const frames = [];
  const clients = [];
  const attachSocket = server.rpc.attachSocket.bind(server.rpc);
  server.rpc.attachSocket = (socket, meta) => {
    socket.on('message', (data, isBinary) => frames.push({ isBinary, bytes: copyOf(data) }));
    const client = attachSocket(socket, meta);
    clients.push(client);
    return client;
  };
  return { frames, clients };
};

const binaryFrames = (frames) => frames.filter((f) => f.isBinary);
/** The framed messages (src/wire.js) among them: a 0x00 first byte. */
const markedFrames = (frames) => binaryFrames(frames).filter((f) => f.bytes[0] === FRAME_MARK);

module.exports = { spyInbound, binaryFrames, markedFrames };
