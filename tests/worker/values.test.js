'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { plainOf } = require('../../src/worker/values.js');
const { createProxy } = require('../../index.js');

const nested = (value, depth) => {
  let made = value;
  for (let i = 0; i < depth; i++) made = { in: made };
  return made;
};

describe('a value on its way to another thread', () => {
  it('should be itself where there is no proxy in it', () => {
    for (const value of [null, undefined, 7, 'text', { a: [1, { b: 2 }] }, [1, 2], new Map([['a', 1]])]) {
      assert.strictEqual(plainOf(value), value);
    }
  });

  it('should have a plain copy in the place of a proxy, wherever it is', () => {
    const state = createProxy({ id: 'ada', roles: ['admin'] }, null);
    const given = { state, list: [1, state], when: new Date(5) };
    const plain = plainOf(given);
    const copy = { id: 'ada', roles: ['admin'] };
    assert.deepStrictEqual(structuredClone(plain), { state: copy, list: [1, copy], when: new Date(5) });
    assert.deepStrictEqual(structuredClone(plainOf(state)), copy);
    assert.deepStrictEqual(structuredClone(plainOf(new Proxy([1, state], {}))), [1, copy]);
    assert.strictEqual(given.state, state, 'what was given is left as it is');
    assert.strictEqual(given.list[1], state);
  });

  it('should keep what is the same the same, a cycle and a hole', () => {
    const state = createProxy({ id: 'ada' }, null);
    const given = { principal: state, session: { state }, sparse: [state, , 3] }; // oxlint-disable-line no-sparse-arrays -- a hole is what is tested
    given.self = given;
    const plain = structuredClone(plainOf(given));
    assert.strictEqual(plain.principal, plain.session.state);
    assert.strictEqual(plain.sparse[0], plain.principal);
    assert.strictEqual(plain.self, plain);
    assert.strictEqual(1 in plain.sparse, false);
    assert.strictEqual(plain.sparse.length, 3);
  });

  it('should keep a key of the peer for what it is', () => {
    const state = createProxy(JSON.parse('{"__proto__":{"isAdmin":true},"id":"ada"}'), null);
    const plain = plainOf({ state }).state;
    assert.deepStrictEqual(Object.keys(plain), ['__proto__', 'id']);
    assert.strictEqual(plain.isAdmin, undefined);
    const inner = createProxy({ n: 1 }, null);
    const holder = JSON.parse('{"__proto__":null}');
    Object.defineProperty(holder, '__proto__', { value: inner, enumerable: true, writable: true, configurable: true });
    const made = plainOf(holder);
    assert.strictEqual(Object.getPrototypeOf(made), Object.prototype);
    assert.deepStrictEqual(Object.getOwnPropertyDescriptor(made, '__proto__').value, { n: 1 });
  });

  it('should leave for the clone to refuse what no copy of its keys would be', () => {
    const { proxy, revoke } = Proxy.revocable({}, {});
    revoke();
    const throwing = { state: createProxy({}, null) };
    Object.defineProperty(throwing, 'odd', {
      enumerable: true,
      get: () => {
        throw new RangeError('not now');
      },
    });
    const values = [new Proxy(new Map([['a', 1]]), {}), new Proxy(new Date(), {}), { proxy }, throwing];
    for (const value of values) assert.strictEqual(plainOf(value), value);
  });

  it('should look no deeper than anybody nests', () => {
    const state = createProxy({ id: 'ada' }, null);
    assert.deepStrictEqual(structuredClone(plainOf(nested(state, 32))), nested({ id: 'ada' }, 32));
    const deep = nested(state, 33);
    assert.strictEqual(plainOf(deep), deep);
    assert.doesNotThrow(() => plainOf(nested(state, 100_000)));
  });
});
