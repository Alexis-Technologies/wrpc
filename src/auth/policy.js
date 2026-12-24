'use strict';

// The per-call authentication policy (`auth`), as data. One base shape for
// every level — server or host, router, unit, procedure, cluster handler —
// and each level adds only the fields that mean something there. The router
// only keeps what each level said (it is bundled for the browser through
// PeerHost, and a page that never sets `auth` must not pay for this); the
// gate checks and resolves it here, when a host is built.

const { ConfigError } = require('../errors.js');

const MAX_TIMER = 2 ** 31 - 1;
// What `revalidate` is when no level says: the store is asked again once a
// minute per connection — cheap, and what notices a session deleted or
// expired in the store under a live socket.
const DEFAULT_REVALIDATE = 60_000;

const BASE_FIELDS = ['enabled', 'authenticate', 'preAuthorize', 'revalidate', 'merge'];
// The fields a level adds to the base. A field of another level is refused
// by name: `revocation` on a procedure would be read by nothing.
const LEVEL_FIELDS = {
  server: ['revocation', 'challenge', 'maxCredentialBytes'],
  host: [],
  router: [],
  unit: ['authz'],
  procedure: ['authz'],
  cluster: ['identity', 'authz'],
};

const IDENTITY_MODES = new Set(['connection', 'call']);
const MERGE_MODES = new Set(['replace', 'compose']);
const REVOCATION_MODES = new Set(['broadcast', 'local']);
const CLUSTER_IDENTITIES = new Set(['node', 'principal']);
// A challenge is written into a WWW-Authenticate header: no line breaks.
const HEADER_TEXT = /^[\t\x20-\x7E\x80-\xFF]+$/;

const EMPTY_LIST = Object.freeze([]);

const isPlainObject = (value) => {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
};

// The JSON a value would travel as, checked the way introspection needs it:
// plain objects, arrays and primitives only, no cycles, bounded depth.
const isJsonValue = (value, depth = 0, seen = new Set()) => {
  if (value === null) return true;
  const kind = typeof value;
  if (kind === 'string' || kind === 'boolean') return true;
  if (kind === 'number') return Number.isFinite(value);
  if (kind !== 'object' || depth > 32 || seen.has(value)) return false;
  if (!Array.isArray(value) && !isPlainObject(value)) return false;
  seen.add(value);
  const keys = Object.keys(value);
  for (let i = 0; i < keys.length; i++) {
    if (!isJsonValue(value[keys[i]], depth + 1, seen)) return false;
  }
  seen.delete(value);
  return true;
};

const fieldsOf = (level) => {
  const extra = LEVEL_FIELDS[level];
  if (extra === undefined) throw new ConfigError(`auth: unknown policy level '${level}'`);
  return new Set(BASE_FIELDS.concat(extra));
};

const ALLOWED = {
  server: fieldsOf('server'),
  host: fieldsOf('host'),
  router: fieldsOf('router'),
  unit: fieldsOf('unit'),
  procedure: fieldsOf('procedure'),
  cluster: fieldsOf('cluster'),
};

const checkRevalidate = (value, label) => {
  if (value === 'call') return;
  if (Number.isInteger(value) && value >= 0 && value <= MAX_TIMER) return;
  throw new ConfigError(`${label}: auth.revalidate must be 'call' or milliseconds from 0 to 2^31 - 1`);
};

const checkServerField = (key, value, label) => {
  if (key === 'revocation' && !REVOCATION_MODES.has(value)) {
    throw new ConfigError(`${label}: auth.revocation must be 'broadcast' or 'local'`);
  }
  if (key === 'challenge' && !(typeof value === 'string' && HEADER_TEXT.test(value))) {
    throw new ConfigError(`${label}: auth.challenge must be a header value such as 'Bearer'`);
  }
  if (key === 'maxCredentialBytes' && !(Number.isInteger(value) && value > 0)) {
    throw new ConfigError(`${label}: auth.maxCredentialBytes must be a positive integer`);
  }
};

// A patch is one level's word, every field present (undefined or null when
// the level says nothing), so every level shares one hidden class.
const createPatch = () => ({
  enabled: undefined,
  identity: undefined,
  authenticate: null,
  preAuthorize: null,
  revalidate: undefined,
  merge: undefined,
  authz: undefined,
  revocation: undefined,
  challenge: undefined,
  maxCredentialBytes: undefined,
  clusterIdentity: undefined,
});

/**
 * One level's `auth` option, checked and frozen: `true` / `false` are the
 * `{ enabled }` shorthands, an object is checked field by field against
 * what this level may carry. `undefined` / `null` say nothing (null back).
 */
const normalizeAuth = (value, level, label) => {
  if (value === undefined || value === null) return null;
  const patch = createPatch();
  if (value === true || value === false) {
    patch.enabled = value;
    return Object.freeze(patch);
  }
  if (!isPlainObject(value)) {
    throw new ConfigError(`${label}: auth must be true, false or an object`);
  }
  const allowed = ALLOWED[level];
  const keys = Object.keys(value);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const field = value[key];
    if (!allowed.has(key)) throw new ConfigError(`${label}: auth.${key} is not an option of the ${level} level`);
    if (field === undefined) continue;
    if (key === 'enabled') {
      if (typeof field !== 'boolean') throw new ConfigError(`${label}: auth.enabled must be a boolean`);
      patch.enabled = field;
    } else if (key === 'authenticate') {
      if (typeof field === 'function') {
        patch.identity = 'call';
        patch.authenticate = field;
      } else if (IDENTITY_MODES.has(field)) {
        patch.identity = field;
      } else {
        throw new ConfigError(`${label}: auth.authenticate must be 'connection', 'call' or a function`);
      }
    } else if (key === 'preAuthorize') {
      if (field !== false && typeof field !== 'function') {
        throw new ConfigError(`${label}: auth.${key} must be a function or false`);
      }
      patch[key] = field;
    } else if (key === 'revalidate') {
      checkRevalidate(field, label);
      patch.revalidate = field;
    } else if (key === 'merge') {
      if (!MERGE_MODES.has(field)) throw new ConfigError(`${label}: auth.merge must be 'replace' or 'compose'`);
      patch.merge = field;
    } else if (key === 'authz') {
      patch.authz = field;
    } else if (key === 'identity') {
      if (!CLUSTER_IDENTITIES.has(field)) {
        throw new ConfigError(`${label}: auth.identity must be 'node' or 'principal'`);
      }
      patch.clusterIdentity = field;
    } else {
      checkServerField(key, field, label);
      patch[key] = field;
    }
  }
  return Object.freeze(patch);
};

// A function list grows only under `compose`; `replace` (the default)
// starts it over with this level's function. `false` takes back what the
// levels above gave, a level that says nothing leaves it.
const layerList = (list, own, mode) => {
  if (own === null) return list;
  if (own === false) return EMPTY_LIST;
  if (mode === 'compose') return list.concat(own);
  return [own];
};

/**
 * The effective policy of a procedure: its levels, top first (server or
 * host, router, unit, procedure), resolved field by field. Scalars take the
 * lowest level that set them; functions follow the `merge` mode in force at
 * the level that brings them (its own, else inherited); a unit's `authz`
 * is the default a procedure's object is merged over.
 */
const resolveAuth = (levels) => {
  let enabled = levels.length > 0;
  let identity = 'call';
  let revalidate = DEFAULT_REVALIDATE;
  let merge = 'replace';
  let authenticate = EMPTY_LIST;
  let preAuthorize = EMPTY_LIST;
  let authz = undefined;
  for (let i = 0; i < levels.length; i++) {
    const patch = levels[i];
    if (patch.merge !== undefined) merge = patch.merge;
    if (patch.enabled !== undefined) enabled = patch.enabled;
    if (patch.identity !== undefined) identity = patch.identity;
    if (patch.revalidate !== undefined) revalidate = patch.revalidate;
    authenticate = layerList(authenticate, patch.authenticate, merge);
    preAuthorize = layerList(preAuthorize, patch.preAuthorize, merge);
    if (patch.authz === undefined) continue;
    authz = isPlainObject(authz) && isPlainObject(patch.authz) ? { ...authz, ...patch.authz } : patch.authz;
  }
  return Object.freeze({
    enabled,
    identity,
    revalidate,
    authenticate: Object.freeze(authenticate),
    // Whether it asks a right at all: what needs the args of an invocation.
    asksRights: preAuthorize.length > 0,
    preAuthorize: Object.freeze(preAuthorize),
    authz,
  });
};

module.exports = { DEFAULT_REVALIDATE, isJsonValue, normalizeAuth, resolveAuth };
