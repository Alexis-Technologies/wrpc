'use strict';

// @alexify/wrpc/protoarray — the official protoarray packet codec: a codec
// both ends NEGOTIATE per connection (protocol.md#packet-codecs), where the
// `codec` option's static one is both-or-neither. Each end offers the
// tokens it speaks, `pa.<form>.<envelope id>` — `t` for the text form, `b`
// for the binary one — and the server picks: its own order of forms, and of
// the envelope versions both ends know, the newest. Nothing in common, or a
// peer that offered nothing, and the connection speaks JSON as before.
//
// The envelope is wRPC's: its versions live in ./snapshots.js and their
// codecs in ./envelope.js, a standalone module protoarray wrote, so this
// subpath needs neither protoarray nor metaschema at run time. Injected,
// `protoarray` (and `binary`, its ./binary subpath) reads the same
// snapshots instead — the bytes are the same — and is what compiles the
// schemas of typed payloads.

const { ConfigError } = require('../errors.js');
const history = require('./snapshots.js');
const { openForm, connectionOf, payloadIndex } = require('./forms.js');
const { isCompiled, utf8Schema, createTable, STATELESS } = require('./payloads.js');
const { ClientPayloads } = require('./client-payloads.js');

const FORMS = ['text', 'binary'];
const BROADCAST_PREFIX = 'wrpc-pa:';
const PREFIX = { text: 'pa.t.', binary: 'pa.b.' };
// The one carrier that cannot carry bytes: its data lines are text.
const TEXT_ONLY = new Set(['sse']);

const INDEX = payloadIndex(history.text[0].snapshot);

const textOnly = (forms) => {
  const out = [];
  for (let i = 0; i < forms.length; i++) if (forms[i] === 'text') out.push('text');
  return out;
};

const checkForms = (forms) => {
  if (!Array.isArray(forms) || forms.length === 0) {
    throw new ConfigError("protoarrayCodec: forms must be a non-empty array of 'text' and 'binary'");
  }
  for (let i = 0; i < forms.length; i++) {
    if (!FORMS.includes(forms[i]) || forms.indexOf(forms[i]) !== i) {
      throw new ConfigError(
        `protoarrayCodec: forms holds ${JSON.stringify(forms[i])} — 'text' and 'binary', once each`,
      );
    }
  }
  return forms.slice();
};

// The envelope codecs of one version: the built-in standalone module's, or
// an injected protoarray's of the same snapshots — held to the same ids, so
// the two write the same wire.
const builtIn = (version) => {
  const module = require('./envelope.js');
  return {
    text: module[`t${history.text[version].id}`],
    binary: module[`b${history.binary[version].id}`],
  };
};

const injected = (protoarray, binary, version) => {
  const of = (form) => {
    const { id, snapshot } = history[form][version];
    const schema = form === 'binary' ? utf8Schema(protoarray, snapshot) : protoarray.Schema.from(snapshot);
    if (schema.id !== id) {
      throw new ConfigError(
        `protoarrayCodec: the injected protoarray reads envelope ${id} as ${schema.id} — a version that writes another wire`,
      );
    }
    return schema;
  };
  const text = of('text');
  const schema = of('binary');
  return {
    text,
    binary:
      binary === null
        ? null
        : {
            toBinary: (value) => binary.toBinary(schema, value),
            fromBinary: (bytes) => binary.fromBinary(schema, bytes),
          },
  };
};

// A host's level of the codec's settings (src/rpc/settings.js): what the
// options name of `{ payloads, carriers, rest, backplane }`.
const settingsOfOptions = (options) => {
  const settings = {};
  const keys = ['payloads', 'carriers', 'rest', 'backplane'];
  for (let i = 0; i < keys.length; i++) if (options[keys[i]] !== undefined) settings[keys[i]] = options[keys[i]];
  return Object.keys(settings).length === 0 ? undefined : settings;
};

// The schemas a client holds of the payloads it may type: `contract`, by key
// (`a:unit/method` … protocol.md#typed-payloads), each a protoarray Schema or
// a schema of a standalone module (`wrpc types --protoarray` writes one).
const contractOf = (contract) => {
  if (contract === undefined || contract === null) return null;
  if (typeof contract !== 'object' || Array.isArray(contract)) {
    throw new ConfigError('protoarrayCodec: contract must be an object of schemas by payload key');
  }
  const out = new Map();
  const keys = Object.keys(contract);
  for (let i = 0; i < keys.length; i++) {
    if (!/^[ardoeq]:[^/\s]+\/\S+$/.test(keys[i])) {
      throw new ConfigError(
        `protoarrayCodec: contract key ${JSON.stringify(keys[i])} is no payload key (a:unit/method, …)`,
      );
    }
    if (!isCompiled(contract[keys[i]])) {
      throw new ConfigError(`protoarrayCodec: contract.${keys[i]} must be a protoarray schema (id, encode, decode)`);
    }
    out.set(keys[i], contract[keys[i]]);
  }
  return out;
};

/**
 * The protoarray packet codec. Options:
 * - `forms`: the forms this end speaks, preferred first — `['text', 'binary']`
 *   by default. A server picks by its own order, a client's order is its
 *   offer's.
 * - `protoarray`, `binary`: `require('@alexify/protoarray')` and
 *   `require('@alexify/protoarray/binary')`, injected — the envelope is then
 *   theirs instead of the built-in module's, and the schemas of typed
 *   payloads compile with them.
 * - `payloads`, `carriers`, `rest`, `backplane`: the host's level of the
 *   `codec` setting (src/rpc/settings.js) — on a server, what a router,
 *   a unit or a procedure leaves unset.
 * - `contract`: on a client, the schemas of the payloads it may type, by key.
 */
const protoarrayCodec = (options = {}) => {
  if (options === null || typeof options !== 'object') {
    throw new ConfigError('protoarrayCodec: options must be an object');
  }
  const { protoarray = null, binary = null } = options;
  if (protoarray !== null && (typeof protoarray !== 'object' || typeof protoarray.Schema?.from !== 'function')) {
    throw new ConfigError("protoarrayCodec: protoarray must be require('@alexify/protoarray')");
  }
  if (binary !== null && (typeof binary.toBinary !== 'function' || typeof binary.fromBinary !== 'function')) {
    throw new ConfigError("protoarrayCodec: binary must be require('@alexify/protoarray/binary')");
  }
  if (binary !== null && protoarray === null) {
    throw new ConfigError(
      'protoarrayCodec: binary is the binary wire of an injected protoarray — inject protoarray too',
    );
  }
  let forms = checkForms(options.forms ?? FORMS);
  if (protoarray !== null && binary === null) {
    if (options.forms !== undefined && forms.includes('binary')) {
      throw new ConfigError(
        "protoarrayCodec: the binary form of an injected protoarray needs binary: require('@alexify/protoarray/binary')",
      );
    }
    forms = textOnly(forms);
  }
  // Newest first: the order a version is looked for in.
  const versions = [];
  for (let version = history.text.length - 1; version >= 0; version--) versions.push(version);
  const codecs = new Map();
  const codecsOf = (version) => {
    let found = codecs.get(version);
    if (found === undefined) {
      found = protoarray === null ? builtIn(version) : injected(protoarray, binary, version);
      codecs.set(version, found);
    }
    return found;
  };
  const formsFor = (carrier) => (TEXT_ONLY.has(carrier) ? textOnly(forms) : forms);
  const tokenOf = (form, version) => `${PREFIX[form]}${history[form][version].id}`;
  // A token this end speaks, as { form, version }; null for any other.
  const read = (token) => {
    if (typeof token !== 'string') return null;
    for (let i = 0; i < forms.length; i++) {
      const form = forms[i];
      if (!token.startsWith(PREFIX[form])) continue;
      const id = token.slice(PREFIX[form].length);
      for (let version = 0; version < history[form].length; version++) {
        if (history[form][version].id === id) return { form, version };
      }
    }
    return null;
  };

  // The form of each token, made once and shared by its connections, and
  // the one codec of a request/response carrier's requests. Only a token
  // `read` knows gets an entry, so neither map outgrows the history.
  const opened = new Map();
  const stateless = new Map();
  const formOf = (token) => {
    let shared = opened.get(token);
    if (shared !== undefined) return shared;
    const found = read(token);
    if (found === null) {
      throw new ConfigError(`protoarrayCodec: ${JSON.stringify(token)} is no token this codec speaks`);
    }
    const { text, binary: wire } = codecsOf(found.version);
    shared = openForm({ token, form: found.form, text, binary: wire, index: INDEX });
    opened.set(token, shared);
    return shared;
  };

  const contract = contractOf(options.contract);
  // The backplane's envelope of every version, by id: the built-in module's,
  // or the injected protoarray's of the same snapshots.
  const broadcasts = new Map();
  const broadcastOf = (version) => {
    const { id, snapshot } = history.broadcast[version];
    let schema = broadcasts.get(id);
    if (schema === undefined) {
      if (protoarray === null) schema = require('./envelope.js')[`r${id}`];
      else {
        schema = protoarray.Schema.from(snapshot);
        if (schema.id !== id) {
          throw new ConfigError(`protoarrayCodec: the injected protoarray reads envelope ${id} as ${schema.id}`);
        }
      }
      broadcasts.set(id, schema);
    }
    return schema;
  };
  // A payload's schema, compiled once: a schema of protoarray's or of a
  // standalone module as it is, anything else (a metaschema Schema, a
  // snapshot) through the injected protoarray — null where there is none,
  // or it is not a schema protoarray reads.
  const compiledOf = new WeakMap();
  // A schema's binary wire: its own (a standalone module written with
  // `binary: true`), or the injected ./binary's — or none.
  const binaryOf = (schema) => {
    if (typeof schema.toBinary === 'function') {
      return { toBinary: (value) => schema.toBinary(value), fromBinary: (bytes) => schema.fromBinary(bytes) };
    }
    if (binary === null) return { toBinary: null, fromBinary: null };
    return {
      toBinary: (value) => binary.toBinary(schema, value),
      fromBinary: (bytes) => binary.fromBinary(schema, bytes),
    };
  };
  const wrap = (schema) => ({
    id: schema.id,
    keys: schema.keys ?? [],
    encode: (value) => schema.encode(value),
    decode: (wire) => schema.decode(wire),
    ...binaryOf(schema),
  });
  // Why a source compiled to nothing: protoarray's own error, by source —
  // what `why` answers, so a host can say it once instead of typing
  // nothing in silence.
  const refused = new WeakMap();
  const compile = (source) => {
    if (source === null || typeof source !== 'object') return null;
    if (compiledOf.has(source)) return compiledOf.get(source);
    let compiled = null;
    if (isCompiled(source)) compiled = wrap(source);
    else if (protoarray !== null) {
      try {
        compiled = wrap(binary === null ? protoarray.Schema.from(source) : utf8Schema(protoarray, source));
      } catch (error) {
        // Not a schema protoarray reads: the payload travels as JSON.
        compiled = null;
        refused.set(source, error);
      }
    }
    compiledOf.set(source, compiled);
    return compiled;
  };

  // A client's schemas of the payloads it may type, by key, compiled — empty
  // without a contract.
  const contracted = () => {
    const out = new Map();
    if (contract !== null) for (const entry of contract) out.set(entry[0], compile(entry[1]));
    return out;
  };

  return {
    name: 'protoarray',
    forms: Object.freeze(forms.slice()),
    settings: settingsOfOptions(options),
    contract: contracted,
    /** The typed payloads of one client, over what it says of its connection (./client-payloads.js). */
    clientPayloads: (host) => new ClientPayloads(host, compile, contracted()),
    /** A payload's schema, compiled, or null where it cannot be (protocol.md#typed-payloads). */
    compile,
    /**
     * Why `compile` answered null for `source`: the injected protoarray's
     * error, the words for a codec that has none to compile with, or null
     * for a source it never refused.
     */
    why(source) {
      if (source === null || typeof source !== 'object' || isCompiled(source)) return null;
      if (protoarray === null) return 'no protoarray was injected to compile schemas with';
      return refused.get(source) ?? null;
    },
    /**
     * A room's event across the backplane (protocol.md#backplane): the
     * envelope as its newest version writes it, `wrpc-pa:<id>:` before
     * it, and back — null for one of a version this end does not know.
     */
    broadcast: {
      prefix: BROADCAST_PREFIX,
      encode(envelope) {
        const version = history.broadcast.length - 1;
        return `${BROADCAST_PREFIX}${history.broadcast[version].id}:${broadcastOf(version).stringify(envelope)}`;
      },
      decode(message) {
        const colon = message.indexOf(':', BROADCAST_PREFIX.length);
        const id = colon < 0 ? '' : message.slice(BROADCAST_PREFIX.length, colon);
        for (let version = 0; version < history.broadcast.length; version++) {
          if (history.broadcast[version].id !== id) continue;
          try {
            const envelope = broadcastOf(version).parse(message.slice(colon + 1));
            for (const key in envelope) {
              if (envelope[key] === null && key !== 'data' && key !== 'rooms') envelope[key] = undefined;
            }
            return envelope;
          } catch {
            return null;
          }
        }
        return null;
      },
    },
    /** The tokens this end offers on `carrier`, preferred first. */
    offers(carrier = 'ws') {
      const own = formsFor(carrier);
      const tokens = [];
      for (let i = 0; i < own.length; i++) {
        for (let j = 0; j < versions.length; j++) tokens.push(tokenOf(own[i], versions[j]));
      }
      return tokens;
    },
    /**
     * The token a server answers an offer with: its first form the offer
     * holds, at the newest version both know — or null, for JSON.
     */
    select(offered, carrier = 'ws') {
      if (!Array.isArray(offered) || offered.length === 0) return null;
      const own = formsFor(carrier);
      for (let i = 0; i < own.length; i++) {
        for (let j = 0; j < versions.length; j++) {
          const token = tokenOf(own[i], versions[j]);
          if (offered.includes(token)) return token;
        }
      }
      return null;
    },
    /** Whether this end speaks `token`. */
    speaks(token) {
      return read(token) !== null;
    },
    /**
     * The codec of one connection that agreed on `token`: the form every
     * connection of the token shares, and a payload table of its own.
     * `payloads: null` is a request/response carrier's — it has no
     * connection to agree on a payload over, so every request of a token is
     * handed the same frozen codec, and nothing is made for one.
     */
    open(token, payloads = undefined) {
      const shared = formOf(token);
      if (payloads !== null) return connectionOf(shared, payloads ?? createTable(shared.form));
      let request = stateless.get(token);
      if (request === undefined) {
        request = Object.freeze(connectionOf(shared, STATELESS[shared.form]));
        stateless.set(token, request);
      }
      return request;
    },
  };
};

module.exports = { protoarrayCodec };
