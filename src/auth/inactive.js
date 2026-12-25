'use strict';

// A procedure that brings an `authorize`, a `preAuthorize`, an `authenticate`
// or an `authz` of its own which nothing runs: a level above turned the policy off and none
// turned it on again, or the host runs no gate at all (a broker binding with
// no `auth`). It looks enforced and is not. Not a mistake by itself —
// `enabled: false` on a server describes a policy without applying it — so a
// host says it in a line (`auth.inactive`) and refuses nothing. Node-only,
// and apart from the gate: a page's bundle carries none of it.

const { normalizeAuth, resolveAuth } = require('./policy.js');

/**
 * `levels`: a procedure's, as the router keeps them (`authFor`); `above`: the
 * host's, normalized, or null for a host that runs no gate.
 */
const isInactive = (levels, above) => {
  const patches = above === null ? [] : above.slice();
  let own = null;
  for (let i = 0; i < levels.length; i++) {
    const patch = normalizeAuth(levels[i].value, levels[i].level, levels[i].label);
    patches.push(patch);
    if (levels[i].level === 'procedure') own = patch;
  }
  if (own === null || own.enabled === false) return false;
  if (above !== null && resolveAuth(patches).enabled) return false;
  const functions = own.authenticate !== null || own.preAuthorize !== null || own.authorize !== null;
  return functions || own.authz !== undefined;
};

// How many names the line carries; `count` says how many there are.
const MAX_NAMED = 10;

const sayInactive = (log, methods, fields = {}) => {
  if (methods.length === 0) return;
  log.warn({ event: 'auth.inactive', ...fields, methods: methods.slice(0, MAX_NAMED), count: methods.length });
};

module.exports = { isInactive, sayInactive };
