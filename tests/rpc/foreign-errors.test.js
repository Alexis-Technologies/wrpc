'use strict';

// An error that is not wRPC's, and the number in its `code`: gRPC, MongoDB
// and the DOMException of `AbortSignal.timeout()` number their failures by
// tables of their own. Taken for wire statuses, they sent the peer their text
// — an address of the inner network, a query with somebody's email in it.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { statusIn } = require('../../src/errors.js');
const { bootServer, connectClient } = require('../helpers/server.js');

const coded = (code, fields = {}) => Object.assign(new Error('secret at 10.1.2.3'), { code, ...fields });
const late = () => new DOMException('secret at 10.1.2.3', 'TimeoutError');

const FOREIGN = {
  'gRPC UNAVAILABLE': () => coded(14, { details: 'connect ECONNREFUSED 10.1.2.3:50051' }),
  'MongoDB Unauthorized': () => coded(13, { name: 'MongoServerError', codeName: 'Unauthorized' }),
  'MongoDB duplicate key': () => coded(11000, { name: 'MongoServerError' }),
  'AbortSignal.timeout()': late,
  'a negative number': () => coded(-32000),
  'a fraction': () => coded(404.5),
  NaN: () => coded(NaN),
  'a success': () => coded(200),
};

const failed = (promise) =>
  promise.then(
    () => assert.fail('it answered'),
    ({ code, message, details }) => ({ code, message, details }),
  );

const PLAIN_500 = { code: 500, message: 'Internal Server Error', details: undefined };

describe('the status of an error that is not wRPC’s', () => {
  it('should be none for a number of somebody else’s table', () => {
    for (const [name, make] of Object.entries(FOREIGN)) assert.equal(statusIn(make()), undefined, name);
    for (const value of [undefined, null, 'x', 14, {}, coded('ECONNREFUSED')]) assert.equal(statusIn(value), undefined);
  });

  it('should be the code of an HTTP failure, set by hand, and whatever a WrpcError says', () => {
    for (const code of [400, 403, 404, 429, 503, 599]) assert.equal(statusIn(coded(code)), code);
    for (const code of [403, 4001, -1, 23]) assert.equal(statusIn(new WrpcError('x', { code })), code);
    // Of another copy of the package: two versions in one tree.
    assert.equal(statusIn(coded(4001, { name: 'WrpcError' })), 4001);
    class OwnError extends WrpcError {
      name = 'OwnError';
    }
    assert.equal(statusIn(new OwnError('x', { code: 4001 })), 4001);
  });

  for (const [name, make] of Object.entries(FOREIGN)) {
    it(`should answer 500 and nothing of the error: ${name}`, async (t) => {
      const fails = async () => {
        throw make();
      };
      const feed = async function* () {
        yield 1;
        throw make();
      };
      const open = { access: 'public' };
      const router = defineRouter({
        p: {
          handler: procedure({ ...open, handler: fails }),
          hook: procedure({ ...open, preHandler: fails, handler: async () => 1 }),
          answers: procedure({ ...open, handler: async () => make() }),
          feed: procedure({ ...open, handler: feed }),
        },
      });
      const { url, origin } = await bootServer(t, { router });
      const client = await connectClient(t, url);
      await client.load('p');
      // A DOMException answered, not thrown, is a value like any other.
      const methods = make === late ? ['handler', 'hook'] : ['handler', 'hook', 'answers'];
      for (const method of methods) {
        assert.deepEqual(await failed(client.call(`p/${method}`, {})), PLAIN_500, method);
      }
      const ended = await new Promise((resolve) => {
        client.api.p.feed.subscribe({}, { onData() {}, onError: resolve });
      });
      assert.deepEqual([ended.code, ended.message, ended.details], [500, 'Internal Server Error', undefined]);
      const response = await fetch(`${origin}/api/p/handler`, { method: 'POST', body: '{}' });
      const text = await response.text();
      assert.equal(response.status, 500);
      assert.doesNotMatch(text, /10\.1\.2\.3/);
    });
  }

  it('should answer a status of the application’s as it did: a WrpcError’s, and an HTTP failure by hand', async (t) => {
    const throws = (error) =>
      procedure({
        access: 'public',
        handler: async () => {
          throw error;
        },
      });
    const router = defineRouter({
      p: {
        own: throws(new WrpcError('Closed for today', { code: 4001, expose: true, details: { until: 9 } })),
        byHand: throws(Object.assign(new Error('No such row'), { code: 404 })),
      },
    });
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    const own = await failed(client.call('p/own', {}));
    assert.deepEqual(own, { code: 4001, message: 'Closed for today', details: { until: 9 } });
    const byHand = await failed(client.call('p/byHand', {}));
    assert.deepEqual(byHand, { code: 404, message: 'No such row', details: undefined });
  });

  it('should hold on the client too: what its answer to an ask failed with', async (t) => {
    const { server, url } = await bootServer(t, { router: defineRouter({ p: { a: async () => 1 } }) });
    const client = await connectClient(t, url);
    client.respond('ask', async () => {
      throw late();
    });
    const [peer] = server.rpc.clients;
    const refused = await failed(peer.ask('ask', {}));
    assert.equal(refused.code, 500);
    assert.doesNotMatch(refused.message, /10\.1\.2\.3/);
  });
});
