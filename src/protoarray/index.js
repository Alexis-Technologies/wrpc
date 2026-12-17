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
const { openForm, payloadIndex } = require('./forms.js');

const FORMS = ['text', 'binary'];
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
    const schema = protoarray.Schema.from(snapshot);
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

/**
 * The protoarray packet codec. Options:
 * - `forms`: the forms this end speaks, preferred first — `['text', 'binary']`
 *   by default. A server picks by its own order, a client's order is its
 *   offer's.
 * - `protoarray`, `binary`: `require('@alexify/protoarray')` and
 *   `require('@alexify/protoarray/binary')`, injected — the envelope is then
 *   theirs instead of the built-in module's.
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

  return {
    name: 'protoarray',
    forms: Object.freeze(forms.slice()),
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
    /** The codec of one connection that agreed on `token`. */
    open(token, payloads = null) {
      const found = read(token);
      if (found === null) {
        throw new ConfigError(`protoarrayCodec: ${JSON.stringify(token)} is no token this codec speaks`);
      }
      const { text, binary: wire } = codecsOf(found.version);
      return openForm({ token, form: found.form, text, binary: wire, index: INDEX, payloads });
    },
  };
};

module.exports = { protoarrayCodec };
