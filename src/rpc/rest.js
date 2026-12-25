'use strict';

const { ConfigError } = require('../errors.js');

// The declarative REST bridge, split out of router.js: the http-mapping
// normalizer, the rest.version strategy, and the per-verb segment trie the
// dispatcher matches requests against. Everything here is COLD by the
// performance conventions — the trees are built when the unit set changes,
// and matchRestTrees runs once per HTTP request, not per packet.

const DEFAULT_VERSION = '*';

const HTTP_METHODS = ['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'];
// Response headers the transport owns — a route may not redeclare them.
const RESERVED_HEADERS = new Set(['content-length', 'set-cookie', 'wrpc-version', 'transfer-encoding', 'connection']);

// The static response headers of a declared route: string -> string, with
// the transport-owned names refused up front.
// RFC 7230: a field name is a token, a field value holds no CR, LF or NUL —
// node's own rule for a value (`ERR_INVALID_CHAR`), mirrored at the seams a
// handler reaches (`http.headers`, `context.http.setHeader`, the fastify
// adapter's reply) so that an engine which does NOT check — uWebSockets.js
// writes what it is given — never sees a value that splits the response,
// and node's refusal is a TypeError where the value was set rather than a
// request left hanging by a response that was never written.
const HEADER_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const HEADER_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/;
const PARAM_SEGMENT = /^:[A-Za-z_$][\w$]*$/;
const STATIC_SEGMENT = /^[^/:*]+$/;

// User-defined names ('__proto__' params included) must land as own
// properties — the same guard router.js applies (see assignKey there); a
// local copy keeps this module dependency-free of the router.
const assignKey = (target, key, value) => {
  Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
};

// A header set at definition is a ConfigError, one set by a handler while
// it runs (`setHeader`) an ArgumentError: the caller names the class.
const checkHeader = (name, value, label, Failure = ConfigError) => {
  if (typeof name !== 'string' || !HEADER_NAME.test(name)) {
    throw new Failure(`${label}: '${String(name)}' is not a header name`);
  }
  if (typeof value !== 'string' || !HEADER_VALUE.test(value)) {
    throw new Failure(`${label}: the value of '${name}' holds a character a header cannot carry`);
  }
};

const normalizeHeaders = (headers) => {
  if (headers === undefined || headers === null) return null;
  if (typeof headers !== 'object' || Array.isArray(headers)) {
    throw new ConfigError('procedure() http.headers must be an object of header name -> value');
  }
  const result = {};
  const names = Object.keys(headers);
  for (let i = 0; i < names.length; i++) {
    const name = names[i];
    const value = headers[name];
    if (typeof value !== 'string') throw new ConfigError(`procedure() http.headers['${name}'] must be a string`);
    if (RESERVED_HEADERS.has(name.toLowerCase())) {
      throw new ConfigError(`procedure() http.headers may not set '${name}': the transport owns it`);
    }
    checkHeader(name, value, 'procedure() http.headers');
    result[name] = value;
  }
  return Object.keys(result).length > 0 ? result : null;
};

// What an endpoint answers need not be JSON — a CSV, an image, a file. A
// string leaves as it is under a Content-Type of its own that is no JSON
// (under any other it is a JSON string, as on every carrier), and so do
// bytes. A host that answers through a framework's reply (`isHosted`) takes
// bytes without a type as well, and streams, which its reply knows to send.
const JSON_TYPE = /^[^;]*[/+]json\s*(?:;|$)/i;

const isJsonType = (type) => type === undefined || JSON_TYPE.test(type);

// A node stream, a web one, a fetch Response — by what a reply does with it.
const isStream = (value) =>
  typeof value.pipe === 'function' || typeof value.getReader === 'function' || typeof value.arrayBuffer === 'function';

/** 'text', 'bytes', 'stream' — or null for a result that can only be JSON, which is nearly every one. */
const kindOf = (result) => {
  if (typeof result === 'string') return 'text';
  if (typeof result !== 'object' || result === null) return null;
  if (result instanceof Uint8Array) return 'bytes';
  return isStream(result) ? 'stream' : null;
};

/** The result itself where it is a stream, or null. */
const streamOf = (result) => (kindOf(result) === 'stream' ? result : null);

const noop = () => {};

// A stream nobody is going to read, closed: it is this side's from the
// moment a handler answered it, and one let go of kept its descriptor for
// good. What fails while it closes is nobody's error — unheard, it would
// end the process.
const discard = (stream) => {
  if (stream === null) return;
  if (typeof stream.destroy === 'function') {
    stream.on?.('error', noop);
    return void stream.destroy();
  }
  // Of the web, or the body of a fetch Response; one that is being read
  // already refuses, and is its reader's to end.
  const body = typeof stream.getReader === 'function' ? stream : stream.body;
  Promise.resolve(body?.cancel?.()).catch(noop);
};

const leavesAsIs = (kind, type, isHosted) => {
  if (kind === null) return false;
  if (kind === 'stream') return isHosted;
  return (isHosted && kind === 'bytes') || !isJsonType(type);
};

// `http.cache` — how a shared cache (a CDN, a browser) may treat the
// route's successful responses. Only a safe method can be cacheable.
const normalizeCache = (cache, method) => {
  if (cache === undefined || cache === null) return null;
  if (typeof cache !== 'object' || Array.isArray(cache)) {
    throw new ConfigError('procedure() http.cache must be an object');
  }
  if (method !== 'GET' && method !== 'HEAD') {
    throw new ConfigError('procedure() http.cache is only valid on GET and HEAD');
  }
  const { maxAge, public: isPublic = false, staleWhileRevalidate = null, etag = true } = cache;
  if (!(Number.isInteger(maxAge) && maxAge >= 0)) {
    throw new ConfigError('procedure() http.cache.maxAge must be an integer >= 0 (seconds)');
  }
  if (staleWhileRevalidate !== null && !(Number.isInteger(staleWhileRevalidate) && staleWhileRevalidate >= 0)) {
    throw new ConfigError('procedure() http.cache.staleWhileRevalidate must be an integer >= 0 (seconds)');
  }
  return { maxAge, public: isPublic === true, staleWhileRevalidate, etag: etag !== false };
};

// The cache policy for ONE response, decided where the session is known.
// `public` is emitted only for a public procedure on a request that
// restored no session and set no cookie; anything session-bearing is
// `private, no-store` whatever the route asked for — one shared cache
// serving one user's answer to another is the failure this exists to stop.
// Returns { control, etag } or null for "no cache headers".
const cacheHeadersFor = (cache, { access, session, cookies }) => {
  if (!cache) return null;
  const bearing = access !== 'public' || session === true || cookies === true;
  if (bearing) return { control: 'private, no-store', etag: false };
  let control = `${cache.public ? 'public' : 'private'}, max-age=${cache.maxAge}`;
  if (cache.staleWhileRevalidate !== null) control += `, stale-while-revalidate=${cache.staleWhileRevalidate}`;
  return { control, etag: cache.etag };
};

const normalizeHttp = (http) => {
  if (http === null || http === undefined) return null;
  if (typeof http !== 'object') throw new ConfigError('procedure() http must be an object');
  const { method, path, status = null, headers, cache } = http;
  if (!HTTP_METHODS.includes(method)) {
    throw new ConfigError(`procedure() http.method must be one of ${HTTP_METHODS.join(', ')}`);
  }
  if (typeof path !== 'string' || !path.startsWith('/')) {
    throw new ConfigError("procedure() http.path must be a string starting with '/'");
  }
  const segments = path === '/' ? [] : path.slice(1).split('/');
  for (let i = 0; i < segments.length; i++) {
    if (!PARAM_SEGMENT.test(segments[i]) && !STATIC_SEGMENT.test(segments[i])) {
      throw new ConfigError(`procedure() http.path has an invalid segment '${segments[i]}' in '${path}'`);
    }
  }
  if (status !== null && !(Number.isInteger(status) && status >= 200 && status <= 599)) {
    throw new ConfigError('procedure() http.status must be an integer HTTP status (200-599)');
  }
  return { method, path, status, headers: normalizeHeaders(headers), cache: normalizeCache(cache, method) };
};

// Router-level REST options; today one strategy: how a versioned unit's
// declared paths surface. `null` means "declared paths verbatim".
const normalizeRestOptions = (rest) => {
  if (rest === undefined || rest === null) return null;
  if (typeof rest !== 'object' || Array.isArray(rest)) {
    throw new ConfigError('defineRouter: rest must be an options object');
  }
  const { version } = rest;
  if (version === undefined) return null;
  if (version !== 'path' && typeof version !== 'function') {
    throw new ConfigError("defineRouter: rest.version must be 'path' or a function (version, path) => path");
  }
  return { version };
};

// The introspection view of an http mapping: the optional keys only when
// set, so a client or `wrpc types` sees `{ method, path, status? }` as
// before and `headers`/`cache` only on routes that declare them.
const publicHttp = (http) => {
  const view = { method: http.method, path: http.path };
  if (http.status !== null && http.status !== undefined) view.status = http.status;
  if (http.headers) view.headers = http.headers;
  if (http.cache) view.cache = http.cache;
  return view;
};

// The version-aware view of a procedure's http mapping: with a rest.version
// strategy, a versioned unit's declared path gains its '/vN' prefix here —
// computed at build/introspection time, never by mutating proc.http
// (Procedure instances are shared across routers by merge()). The version
// token already carries the 'v' ('auth.v1' -> 'v1'), so 'path' is a plain
// prefix. The one seam serves the trie, restRoutes() and introspect(), which
// is what keeps dispatch, host adapters and clients version-consistent.
const effectiveHttp = (http, version, restOptions) => {
  if (!http || version === DEFAULT_VERSION || !restOptions?.version) return http;
  const spec = restOptions.version;
  const path =
    typeof spec === 'function' ? spec(version, http.path) : `/${version}${http.path === '/' ? '' : http.path}`;
  if (typeof path !== 'string' || !path.startsWith('/')) {
    throw new ConfigError(`rest.version must produce a path starting with '/', got ${JSON.stringify(path)}`);
  }
  return { ...http, path };
};

// Every version of every unit in a router's table (unit -> Map(version ->
// entry)), with the key it is addressed by: 'unit' for the default version,
// 'unit.vN' otherwise.
const unitVersions = function* (units) {
  for (const byUnit of units) {
    const unit = byUnit[0];
    for (const byVersion of byUnit[1]) {
      const version = byVersion[0];
      const unitKey = version === DEFAULT_VERSION ? unit : `${unit}.${version}`;
      yield { unit, version, unitKey, entry: byVersion[1] };
    }
  }
};

const makeNode = () => ({ static: new Map(), param: null, terminal: null });

// Walks one verb's trie along a declared path, growing it where the path is
// new, and answers the node the route ends at; `label` names the route in a
// conflict.
const placeRoute = (root, segments, paramNames, method, label) => {
  let node = root;
  for (let i = 0; i < segments.length; i++) {
    const segment = segments[i];
    if (segment.startsWith(':')) {
      const name = segment.slice(1);
      if (node.param && node.param.name !== name) {
        throw new ConfigError(
          `REST route conflict: ${method} ':${node.param.name}' and ':${name}' at the same position ` +
            `(${label} vs an earlier route)`,
        );
      }
      node.param ??= { name, node: makeNode() };
      paramNames.push(name);
      node = node.param.node;
      continue;
    }
    let next = node.static.get(segment);
    if (!next) {
      next = makeNode();
      node.static.set(segment, next);
    }
    node = next;
  }
  return node;
};

// The per-verb segment trie over every procedure's effective http mapping,
// or null when no procedure declares one. Throws on conflicting routes —
// a definition error, loud at build time.
const buildRestTrees = (units, restOptions) => {
  let trees = null;
  for (const { version, unitKey, entry } of unitVersions(units)) {
    for (const methodEntry of entry.methods) {
      const methodName = methodEntry[0];
      const proc = methodEntry[1];
      if (!proc.http) continue;
      trees ??= new Map();
      // Effective, not declared: with rest.version, two versions of one
      // declared path diverge by their '/vN' prefix BEFORE the conflict
      // check below ever sees them.
      const http = effectiveHttp(proc.http, version, restOptions);
      const { method, path } = http;
      let root = trees.get(method);
      if (!root) {
        root = makeNode();
        trees.set(method, root);
      }
      const segments = path === '/' ? [] : path.slice(1).split('/');
      const paramNames = [];
      const node = placeRoute(root, segments, paramNames, method, `${unitKey}/${methodName}`);
      if (node.terminal) {
        const existing = node.terminal;
        throw new ConfigError(
          `REST route conflict: ${method} ${path} is declared by both ` +
            `${existing.unitKey}/${existing.methodName} and ${unitKey}/${methodName}`,
        );
      }
      node.terminal = { proc, unitKey, methodName, paramNames, http };
    }
  }
  return trees;
};

// Depth first, a segment's own name before the parameter at that place — and
// BACK to the parameter when the name led nowhere. It used to commit to the
// name: with `/users/me/settings` and `/users/:id` declared, `GET /users/me`
// walked into `me`, found no route there, and answered "no such path" — so
// the request fell through to the conventional `/:unit/:method` mode and ran
// whatever procedure `users/me` named, or was a 404 for a path `:id` covers.
// A branch is entered once per request and the depth is that of the routes
// the application declared, not of the URL: a path longer than every route
// stops at the first place nothing continues it.
const descend = (node, segments, index, values) => {
  if (index === segments.length) return node.terminal;
  const segment = segments[index];
  const named = node.static.get(segment);
  if (named !== undefined) {
    const route = descend(named, segments, index + 1, values);
    if (route !== null) return route;
  }
  if (node.param === null) return null;
  values.push(segment);
  const route = descend(node.param.node, segments, index + 1, values);
  if (route === null) values.pop();
  return route;
};

const walk = (node, segments) => {
  if (!node) return null;
  const values = [];
  const route = descend(node, segments, 0, values);
  return route === null ? null : { route, values };
};

/**
 * Matches an HTTP verb and decoded path segments against the trie set.
 * Returns null (no path match — the caller falls back to the conventional
 * /:unit/:method mode), `{ allowed }` (some OTHER verb matches this path —
 * a 405 with an Allow list), or the full route
 * `{ proc, unitKey, methodName, params, http }`.
 */
const matchRestTrees = (trees, method, segments) => {
  if (!trees) return null;
  // HEAD is answered by the GET route (RFC 9110 9.3.2): the host strips the
  // body, the headers — the cache policy's included — are the GET's.
  const hit = walk(trees.get(method), segments) ?? (method === 'HEAD' ? walk(trees.get('GET'), segments) : null);
  if (hit) {
    const params = {};
    for (let i = 0; i < hit.route.paramNames.length; i++) {
      assignKey(params, hit.route.paramNames[i], hit.values[i]);
    }
    const { proc, unitKey, methodName, http } = hit.route;
    return { proc, unitKey, methodName, params, http };
  }
  // No route under this verb — probe the other verbs' trees so the answer
  // distinguishes "unknown path" (fall through, maybe the conventional mode
  // knows it) from "known path, wrong verb" (405).
  const allowed = [];
  for (const entry of trees) {
    if (entry[0] !== method && walk(entry[1], segments)) allowed.push(entry[0]);
  }
  return allowed.length > 0 ? { allowed } : null;
};

/** Every declared REST route — what a host adapter registers natively. */
const collectRestRoutes = (units, restOptions) => {
  const routes = [];
  for (const { version, unitKey, entry } of unitVersions(units)) {
    for (const methodEntry of entry.methods) {
      const proc = methodEntry[1];
      if (!proc.http) continue;
      routes.push({ unitKey, methodName: methodEntry[0], proc, http: effectiveHttp(proc.http, version, restOptions) });
    }
  }
  return routes;
};

module.exports = {
  RESERVED_HEADERS,
  checkHeader,
  isJsonType,
  kindOf,
  streamOf,
  discard,
  leavesAsIs,
  cacheHeadersFor,
  normalizeHttp,
  normalizeRestOptions,
  publicHttp,
  effectiveHttp,
  unitVersions,
  buildRestTrees,
  matchRestTrees,
  collectRestRoutes,
};
