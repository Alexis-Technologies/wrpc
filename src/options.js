'use strict';

// The keys an option object takes. One that nobody reads is refused by name
// where the object is taken, since 4.0: `procedure({ hooks: { preValidation } })`
// and `new RpcServer({ authorize })` were taken without a word, and the check
// they look like never ran. Browser-reachable, through the router.

const { ConfigError } = require('./errors.js');
const { HOOK_PHASES } = require('./lifecycle.js');

const AUTH_KEYS = new Set(['authenticate', 'preAuthorize', 'authorize', 'authz', 'revalidate', 'afterQueue']);
const PHASES = new Set(HOOK_PHASES);
// For what a constructor's destructuring left over.
const NO_KEYS = new Set();

// Where a key that means something elsewhere belongs.
const placeOf = (key, isProcedure) => {
  if (AUTH_KEYS.has(key)) return ` — it goes into auth: { ${key} }`;
  if (!isProcedure) return PHASES.has(key) ? ` — it goes into hooks: { ${key} }` : '';
  if (key === 'hooks') return ' — a procedure takes each phase as a key of its own, beside its handler';
  return key === 'subscription' ? ' — a feed is an async generator, or procedure.subscription()' : '';
};

/**
 * Refuses a key of `options` that is not in `allowed` (a Set). A key set to
 * undefined says nothing, and neither do `options` that are no object: what
 * takes them has its own word on that. `isProcedure`: hooks stand beside the
 * other options there, and under `hooks` everywhere else.
 */
const checkKeys = (options, allowed, label, isProcedure = false) => {
  if (typeof options !== 'object' || options === null) return;
  const keys = Object.keys(options);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    if (allowed.has(key) || options[key] === undefined) continue;
    throw new ConfigError(`${label}: unknown option '${key}'${placeOf(key, isProcedure)}`);
  }
};

module.exports = { NO_KEYS, checkKeys };
