'use strict';

// A worker and its pages in one process: `self` is what WrpcClientProxy
// listens on, and a page dials it as it would a ServiceWorker, over a
// MessagePort of its own. `self` is a global, so there is one worker at a
// time. Not a *.test.js: node --test must not run helpers.

const { WrpcClient } = require('../../index.js');
const { ClientEventTransport } = require('../../src/worker/index.js');

/** Makes this process a worker until the test ends; what a page hands connect() as `worker`. */
const workerScope = (t) => {
  const listeners = [];
  const saved = globalThis.self;
  globalThis.self = {
    addEventListener: (type, listener) => listeners.push({ type, listener }),
    location: { protocol: 'http:', host: '127.0.0.1' },
  };
  t.after(() => {
    if (saved === undefined) delete globalThis.self;
    else globalThis.self = saved;
  });
  const postMessage = (data, transfer = []) => {
    for (const { type, listener } of listeners) if (type === 'message') listener({ data, ports: transfer });
  };
  return { postMessage };
};

/**
 * A page behind that worker: its client, and what reached its port — the
 * texts, and the bytes of the stream chunks.
 */
const openPage = async (t, worker, options = {}) => {
  const page = { client: null, texts: [], bytes: 0, errors: [] };
  class PageTransport extends ClientEventTransport {
    emit(name, data) {
      if (name === 'message') {
        if (typeof data === 'string') page.texts.push(data);
        else page.bytes += data.byteLength;
      }
      return super.emit(name, data);
    }
  }
  page.client = await WrpcClient.connect('ws://page', {
    transport: PageTransport,
    worker,
    heartbeat: false,
    reconnect: false,
    ...options,
  });
  page.client.on('error', (error) => page.errors.push(error));
  t.after(() => page.client.close());
  return page;
};

module.exports = { workerScope, openPage };
