'use strict';

// The bodies fastify reads for wRPC, and the ones wRPC reads itself.
//
// fastify parses a JSON body before the application's preValidation hooks,
// which is what they are written for — and refuses one that is no JSON
// before they ran. A preParsing hook is to see the body as it arrived: a
// route that has one keeps its bytes, and hands fastify something it can
// parse.

const { Readable } = require('node:stream');

const { receiveBody } = require('./common.js');
const { WrpcError } = require('../errors.js');

const JSON_BODY = /^application\/json\b/i;
const isJsonBody = (headers) => JSON_BODY.test(headers['content-type'] ?? '');

const isJsonText = (bytes) => {
  try {
    JSON.parse(bytes.toString());
    return true;
  } catch {
    return false;
  }
};

class KeptBodies {
  // request → `{ bytes, isRead }`: its body as it arrived, and whether
  // fastify was handed the same — `request.body` is then the body too.
  #bodies = new WeakMap();
  #codecType;

  /** `codecType`: the type of a body codec of the application's (`codec.rest`), whose bodies are kept too. */
  constructor(codecType = null) {
    this.#codecType = codecType;
  }

  /** The body of a request that was kept, `{ bytes, isRead }`, or undefined. */
  of(request) {
    return this.#bodies.get(request);
  }

  /**
   * A fastify preParsing hook: the body is read here, held to the route's
   * limit, and fastify is handed its bytes back — or `null` for what is no
   * JSON (a sealed body): its parser would refuse it before the
   * application's own hooks asked who sent it, and what it hides is known
   * only once a preParsing hook of wRPC's opened it.
   */
  async keep(request, payload) {
    const { headers } = request;
    const isJson = isJsonBody(headers);
    const isCoded = this.#codecType !== null && (headers['content-type'] ?? '').startsWith(this.#codecType);
    if (!isJson && !isCoded) return payload;
    let bytes = null;
    try {
      bytes = await receiveBody(payload, request.routeOptions.bodyLimit);
    } catch (error) {
      if (error.code !== 400) throw error;
      throw new WrpcError('Request body is too large', { code: 413, statusCode: 413 });
    }
    // Nothing arrived: fastify's own word on it.
    if (bytes === null) return Readable.from([]);
    const isRead = isJson && isJsonText(bytes);
    this.#bodies.set(request, { bytes, isRead });
    const handed = Readable.from([!isJson || isRead ? bytes : Buffer.from('null')]);
    // What the length of the request is checked against: what arrived.
    handed.receivedEncodedLength = payload.receivedEncodedLength ?? bytes.length;
    return handed;
  }
}

module.exports = { isJsonBody, KeptBodies };
