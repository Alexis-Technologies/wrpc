'use strict';

// How the threads of a group listen for connections. A socket cannot be
// handed from one thread to another, so each has a listener of its own:
//
//   { port }   all on one port. The kernel gives each connection to one of
//              the listeners (SO_REUSEPORT), where it does that at all: Linux,
//              and a Node.js that asks for it. Found out by trying.
//   { ports }  one for each thread, behind a balancer of the application's.

const net = require('node:net');

const { checkKeys } = require('../options.js');
const { ConfigError } = require('../errors.js');

const LISTEN_KEYS = new Set(['port', 'ports', 'host']);
const MAX_PORT = 65_535;
// What binding says where the platform has no such option.
const UNSUPPORTED = new Set(['ENOTSUP', 'EOPNOTSUPP', 'EINVAL', 'ENOPROTOOPT', 'EADDRINUSE']);

const bind = (options) =>
  new Promise((resolve, reject) => {
    const server = net.createServer((socket) => socket.destroy());
    server.once('error', reject);
    server.listen(options, () => resolve(server));
  });

const release = (server) =>
  new Promise((resolve) => {
    server.close(resolve);
  });

/**
 * A listener on a free port that others may share, or null where two
 * listeners cannot share one. An older Node.js takes the option and does
 * nothing about it, so only a second listener tells.
 */
const reserve = async (host) => {
  let first = null;
  try {
    first = await bind({ host, port: 0, reusePort: true });
    const second = await bind({ host, port: first.address().port, reusePort: true });
    await release(second);
    return first;
  } catch (error) {
    if (first !== null) await release(first);
    // A host that is not this machine's, say: no word on what was asked.
    if (!UNSUPPORTED.has(error.code)) throw error;
    return null;
  }
};

const portOf = (label, port) => {
  if (Number.isInteger(port) && port >= 0 && port <= MAX_PORT) return port;
  throw new ConfigError(`${label} must be a port, 0 to ${MAX_PORT}`);
};

class Listening {
  #label;
  #host;
  #ports;
  #size;
  // Whether the threads are on one port, each with a listener of its own.
  isShared = false;
  #reserved = null;

  constructor(label, { host, port, ports }, size) {
    this.#label = label;
    this.#host = host;
    this.#ports = ports ?? [port];
    this.#size = size;
  }

  /** Before the threads start: whether the port can be shared, and which it is where any will do. */
  async prepare() {
    if (this.#size === this.#ports.length) return;
    const reserved = await reserve(this.#host);
    if (reserved === null) {
      throw new ConfigError(
        `${this.#label}: ${this.#size} threads cannot listen on one port here ` +
          `(SO_REUSEPORT: Linux, Node.js 22.12 or later). Give it ports, one for each thread, or size: 1`,
      );
    }
    this.isShared = true;
    if (this.#ports[0] !== 0) return void (await release(reserved));
    this.#ports[0] = reserved.address().port;
    this.#reserved = reserved;
  }

  /** The threads listen, or never will. */
  async settle() {
    const reserved = this.#reserved;
    this.#reserved = null;
    if (reserved !== null) await release(reserved);
  }

  /** `host.listen` of a thread: options of its server. */
  optionsFor(slot) {
    const listen = { port: this.#ports[this.isShared ? 0 : slot], reusePort: this.isShared };
    if (this.#host !== undefined) listen.host = this.#host;
    return listen;
  }

  /**
   * Where the server of a thread says it listens. A port it chose is kept for
   * the thread that comes after it; one it was not given is a mistake.
   */
  accept(slot, address) {
    const port = address?.port;
    if (typeof port !== 'number') return;
    const place = this.isShared ? 0 : slot;
    if (this.#ports[place] === 0) this.#ports[place] = port;
    if (this.#ports[place] === port) return;
    throw new ConfigError(
      `${this.#label}: its server listens on ${port}, not on ${this.#ports[place]}: give it ...host.listen`,
    );
  }
}

/** The `listen` of a group and the size it makes the group, checked. */
const listeningOf = (label, listen, size, defaultSize) => {
  if (listen === undefined) return { listening: null, size: size ?? defaultSize };
  if (typeof listen !== 'object' || listen === null) throw new ConfigError(`${label}: listen must be an object`);
  checkKeys(listen, LISTEN_KEYS, `${label}: listen`);
  const { host, port, ports } = listen;
  if (host !== undefined && (typeof host !== 'string' || host === '')) {
    throw new ConfigError(`${label}: listen.host must be a non-empty string`);
  }
  if ((port === undefined) === (ports === undefined)) {
    throw new ConfigError(`${label}: listen needs a port, or ports — one for each thread`);
  }
  if (ports === undefined) {
    const count = size ?? defaultSize;
    portOf(`${label}: listen.port`, port);
    return { listening: new Listening(label, { host, port }, count), size: count };
  }
  if (!Array.isArray(ports) || ports.length === 0) {
    throw new ConfigError(`${label}: listen.ports must be an array of ports`);
  }
  const taken = new Set();
  for (let i = 0; i < ports.length; i++) {
    portOf(`${label}: listen.ports[${i}]`, ports[i]);
    if (ports[i] !== 0 && taken.has(ports[i])) throw new ConfigError(`${label}: listen.ports names ${ports[i]} twice`);
    taken.add(ports[i]);
  }
  if (size !== undefined && size !== ports.length) {
    throw new ConfigError(`${label}: ${ports.length} listen.ports for ${size} threads: one for each`);
  }
  return { listening: new Listening(label, { host, ports: ports.slice() }, ports.length), size: ports.length };
};

module.exports = { listeningOf };
