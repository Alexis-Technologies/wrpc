'use strict';

// Structured clone refuses every Proxy, and wRPC makes one itself: the state
// of a session writes itself to the store through one (src/rpc/sessions.js).
// A handler puts it wherever it would put an object — in a result, an event,
// `context.state` — and what crosses to the other thread is what it stands
// for, as JSON makes of it for a client.

const { types } = require('node:util');

// What is deeper stays as it is, for the clone to refuse.
const MAX_DEPTH = 32;

// A proxy answers for what is behind it: one over a Map or an instance is no
// container, for the copy of its keys would be an empty object and no refusal.
const isContainer = (value) => {
  if (Array.isArray(value)) return true;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
};

// One object is one copy, however often it is met: a clone keeps what is the
// same the same, and a cycle a cycle.
const copyOf = (value, seen, depth) => {
  if (typeof value !== 'object' || value === null || depth > MAX_DEPTH) return value;
  const known = seen.copies.get(value);
  if (known !== undefined) return known;
  if (!isContainer(value)) return value;
  if (types.isProxy(value)) seen.hasProxy = true;
  const copy = Array.isArray(value) ? value.slice() : { ...value };
  seen.copies.set(value, copy);
  const keys = Object.keys(copy);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const own = copyOf(copy[key], seen, depth + 1);
    if (own !== copy[key]) copy[key] = own;
  }
  return copy;
};

/**
 * `value` with a plain copy in the place of every proxy in it, or `value`
 * itself where there is none or it cannot be read. Never throws: it is asked
 * once a clone was refused, and that refusal says more.
 */
const plainOf = (value) => {
  const seen = { copies: new Map(), hasProxy: false };
  try {
    const copy = copyOf(value, seen, 0);
    return seen.hasProxy ? copy : value;
  } catch {
    // A getter threw, or a proxy is revoked.
    return value;
  }
};

module.exports = { plainOf };
