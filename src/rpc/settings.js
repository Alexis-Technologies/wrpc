'use strict';

// The settings a procedure is validated and serialized under, and the
// levels they are read from: the host's (RpcServer, PeerHost), the
// router's, the unit's (its reserved keys) and the procedure's own — an
// outbound event's descriptor (`emits.<e>`) for what an event is
// serialized with. Each FIELD is taken from the nearest level that sets
// it, so a procedure switches off what its router turned on, and the
// reverse, without repeating the rest. Resolved once, when a router is
// built or bound to its host: a call reads the outcome, never the levels.
//
// The compilers have fastify's names and shapes — `validatorCompiler`
// ({ schema, httpPart, ... }) => validate and `serializerCompiler`
// ({ schema, httpStatus, ... }) => (value) => string — so no schema
// library is wired in; an object with compile(schema) — ajv itself,
// fast-json-stringify behind a { compile } — is taken as it is.

const { ConfigError } = require('../errors.js');

// The keys a unit definition reserves for these settings, beside `on`,
// `hooks`, `auth`, `emits` and `consumes`. `codec` is what a negotiated
// packet codec (@alexify/wrpc/protoarray) does at that level: which
// payloads it types, on which carriers, and whether it frames REST bodies
// and the backplane.
const SETTING_KEYS = Object.freeze(['validatorCompiler', 'serializerCompiler', 'validation', 'serializer', 'codec']);

const EMPTY_SETTINGS = Object.freeze({});

// What a level with nothing set resolves to: input validated, output not
// (a serializer, when one is compiled, is what shapes a result), and the
// serializer used wherever a schema and a compiler give one.
// The codec types nothing unless a level says so — every payload part off,
// REST and the backplane JSON — and, once a part is on, on every carrier.
const PAYLOAD_PARTS = Object.freeze(['args', 'result', 'data', 'returns']);
const CARRIERS = Object.freeze(['ws', 'http', 'sse', 'port', 'wt', 'webrtc', 'broker']);
const NO_CODEC = Object.freeze({
  args: false,
  result: false,
  data: false,
  returns: false,
  carriers: Object.freeze({ ws: true, http: true, sse: true, port: true, wt: true, webrtc: true, broker: true }),
  rest: false,
  backplane: false,
});

// Where a procedure's queue stands among the phases of a call, by the phase
// it comes before: whoever waits in it has been through what is above, and
// holds what it took there. A level of the host's and the router's for all,
// a procedure's own as `queue.before`.
const QUEUE_PLACES = Object.freeze(['preValidation', 'authorize', 'preHandler', 'handler']);
const queuePlaceOf = (value, name, label) => {
  if (value === undefined || QUEUE_PLACES.includes(value)) return value;
  throw new ConfigError(`${label}: ${name} must be one of '${QUEUE_PLACES.join("', '")}'`);
};

const DEFAULTS = Object.freeze({
  queueBefore: 'preHandler',
  validatorCompiler: null,
  serializerCompiler: null,
  input: true,
  output: false,
  serializer: true,
  codec: NO_CODEC,
});

const isCompilerObject = (value) => typeof value === 'object' && value !== null && typeof value.compile === 'function';

// A compiler of either spelling, as the function fastify calls. `null` and
// `false` say "none from here down": a level may take back what a level
// above gave.
const compilerOf = (value, name, label) => {
  if (value === undefined) return undefined;
  if (value === null || value === false) return null;
  if (typeof value === 'function') return value;
  if (isCompilerObject(value)) return ({ schema }) => value.compile(schema);
  throw new ConfigError(
    `${label}: ${name} must be a function ({ schema, ... }) => ${name === 'validatorCompiler' ? 'validate' : 'serialize'}, ` +
      'or an object with compile(schema)',
  );
};

const flagOf = (value, name, label) => {
  if (value === undefined || typeof value === 'boolean') return value;
  throw new ConfigError(`${label}: ${name} must be a boolean`);
};

// 3.x spelled the compilers inside `validation`; 4.0 gave the key to the
// switches. Said by name, so the upgrade is one rename and no guessing.
const validationOf = (value, label) => {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConfigError(`${label}: validation must be an object { input?, output? }`);
  }
  if (value.ajv !== undefined || value.serializer !== undefined) {
    throw new ConfigError(
      `${label}: validation.ajv and validation.serializer are validatorCompiler and serializerCompiler since 4.0 — ` +
        'validation holds the switches { input?, output? } now',
    );
  }
  const keys = Object.keys(value);
  for (let i = 0; i < keys.length; i++) {
    if (keys[i] !== 'input' && keys[i] !== 'output') {
      throw new ConfigError(`${label}: unknown key validation.${keys[i]} — validation takes { input?, output? }`);
    }
  }
  return Object.freeze({
    input: flagOf(value.input, 'validation.input', label),
    output: flagOf(value.output, 'validation.output', label),
  });
};

// `codec` at a level: `true` types every payload part, `false` turns the
// codec's every switch off; the object form names them —
// `{ payloads: boolean | { args, result, data, returns }, carriers: { ws, http,
// sse, port, wt, webrtc, broker }, rest, backplane }`. Unset parts are left
// to the levels above.
const codecOf = (value, label) => {
  if (value === undefined) return undefined;
  if (value === true || value === false) {
    const codec = { args: value, result: value, data: value, returns: value };
    if (!value) {
      codec.rest = false;
      codec.backplane = false;
    }
    return Object.freeze(codec);
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConfigError(`${label}: codec must be a boolean or an object { payloads?, carriers?, rest?, backplane? }`);
  }
  const keys = Object.keys(value);
  for (let i = 0; i < keys.length; i++) {
    if (!['payloads', 'carriers', 'rest', 'backplane'].includes(keys[i])) {
      throw new ConfigError(
        `${label}: unknown key codec.${keys[i]} — codec takes { payloads?, carriers?, rest?, backplane? }`,
      );
    }
  }
  const codec = {};
  const { payloads, carriers } = value;
  if (typeof payloads === 'boolean') {
    for (let i = 0; i < PAYLOAD_PARTS.length; i++) codec[PAYLOAD_PARTS[i]] = payloads;
  } else if (payloads !== undefined) {
    if (typeof payloads !== 'object' || payloads === null || Array.isArray(payloads)) {
      throw new ConfigError(
        `${label}: codec.payloads must be a boolean or an object { args?, result?, data?, returns? }`,
      );
    }
    const parts = Object.keys(payloads);
    for (let i = 0; i < parts.length; i++) {
      if (!PAYLOAD_PARTS.includes(parts[i])) throw new ConfigError(`${label}: unknown key codec.payloads.${parts[i]}`);
      codec[parts[i]] = flagOf(payloads[parts[i]], `codec.payloads.${parts[i]}`, label);
    }
  }
  if (carriers !== undefined) {
    if (typeof carriers !== 'object' || carriers === null || Array.isArray(carriers)) {
      throw new ConfigError(`${label}: codec.carriers must be an object of booleans by carrier`);
    }
    const names = Object.keys(carriers);
    const own = {};
    for (let i = 0; i < names.length; i++) {
      if (!CARRIERS.includes(names[i])) {
        throw new ConfigError(`${label}: unknown carrier codec.carriers.${names[i]} — one of ${CARRIERS.join(', ')}`);
      }
      own[names[i]] = flagOf(carriers[names[i]], `codec.carriers.${names[i]}`, label);
    }
    codec.carriers = Object.freeze(own);
  }
  if (value.rest !== undefined) codec.rest = flagOf(value.rest, 'codec.rest', label);
  if (value.backplane !== undefined) codec.backplane = flagOf(value.backplane, 'codec.backplane', label);
  return Object.freeze(codec);
};

// A method a unit was given under one of the reserved names reads as one —
// a function, a Procedure-shaped object, an options bag with a handler —
// and is refused by name rather than taken for a setting.
const isMethodLike = (value) =>
  typeof value === 'function' ||
  (typeof value === 'object' &&
    value !== null &&
    (typeof value.handler === 'function' || typeof value.invoke === 'function'));

/**
 * One level's settings out of an options bag (a router's options, a unit's
 * definition, a procedure's options, a host's options, an `emits` entry),
 * frozen; the keys it does not hold are not set. `codec: false` keeps the
 * key out where the bag uses it for something else (a host's packet codec:
 * its level of `codec` is the codec's own `settings`).
 */
const settingsOf = (source, label, { codec = true, unit = false } = {}) => {
  if (source === null || source === undefined) return EMPTY_SETTINGS;
  if (unit) {
    for (let i = 0; i < SETTING_KEYS.length; i++) {
      const key = SETTING_KEYS[i];
      if (
        Object.hasOwn(source, key) &&
        isMethodLike(source[key]) &&
        key !== 'validatorCompiler' &&
        key !== 'serializerCompiler'
      ) {
        throw new ConfigError(
          `${label}.${key} is a reserved unit key since 4.0 — rename the method ` +
            `(its wire target changes for clients too)`,
        );
      }
    }
  }
  const codecSettings = codec ? codecOf(source.codec, label) : undefined;
  const validatorCompiler = compilerOf(source.validatorCompiler, 'validatorCompiler', label);
  const serializerCompiler = compilerOf(source.serializerCompiler, 'serializerCompiler', label);
  const validation = validationOf(source.validation, label);
  const serializer = flagOf(source.serializer, 'serializer', label);
  const queueBefore = queuePlaceOf(source.queueBefore, 'queueBefore', label);
  if (unit && queueBefore !== undefined) {
    throw new ConfigError(`${label}: queueBefore is a router's or a host's — a procedure says queue: { before }`);
  }
  if (
    queueBefore === undefined &&
    validatorCompiler === undefined &&
    serializerCompiler === undefined &&
    validation === undefined &&
    serializer === undefined &&
    codecSettings === undefined
  ) {
    return EMPTY_SETTINGS;
  }
  const settings = {};
  if (validatorCompiler !== undefined) settings.validatorCompiler = validatorCompiler;
  if (serializerCompiler !== undefined) settings.serializerCompiler = serializerCompiler;
  if (validation !== undefined) settings.validation = validation;
  if (serializer !== undefined) settings.serializer = serializer;
  if (codecSettings !== undefined) settings.codec = codecSettings;
  if (queueBefore !== undefined) settings.queueBefore = queueBefore;
  return Object.freeze(settings);
};

// Two levels of `codec`: each part, and each carrier, from the nearer.
const overlayCodec = (far, near) => {
  const merged = { ...far, ...near };
  if (far.carriers !== undefined && near.carriers !== undefined) {
    merged.carriers = Object.freeze({ ...far.carriers, ...near.carriers });
  }
  return Object.freeze(merged);
};

/** Two levels as one: each field of `near` over the same field of `far`. */
const overlay = (far, near) => {
  if (near === EMPTY_SETTINGS) return far;
  if (far === EMPTY_SETTINGS) return near;
  const merged = { ...far, ...near };
  if (far.validation !== undefined && near.validation !== undefined) {
    merged.validation = Object.freeze({
      input: near.validation.input ?? far.validation.input,
      output: near.validation.output ?? far.validation.output,
    });
  }
  if (far.codec !== undefined && near.codec !== undefined) merged.codec = overlayCodec(far.codec, near.codec);
  return Object.freeze(merged);
};

// What a level's `codec` leaves of the resolved one above it: each part it
// set, each carrier it named.
const resolveCodec = (resolved, level) => {
  const next = { ...resolved };
  for (let i = 0; i < PAYLOAD_PARTS.length; i++) {
    const part = PAYLOAD_PARTS[i];
    if (level[part] !== undefined) next[part] = level[part];
  }
  if (level.carriers !== undefined) {
    const carriers = { ...resolved.carriers };
    for (const name in level.carriers) if (level.carriers[name] !== undefined) carriers[name] = level.carriers[name];
    next.carriers = Object.freeze(carriers);
  }
  if (level.rest !== undefined) next.rest = level.rest;
  if (level.backplane !== undefined) next.backplane = level.backplane;
  return Object.freeze(next);
};

/**
 * The effective settings of one procedure or event: `levels` top first —
 * host, router(s), unit, the procedure's own — each field from the last
 * level that set it, the defaults under all of them.
 */
const resolveSettings = (levels) => {
  let { validatorCompiler, serializerCompiler, input, output, serializer, codec, queueBefore } = DEFAULTS;
  for (let i = 0; i < levels.length; i++) {
    const level = levels[i];
    if (level === EMPTY_SETTINGS || level === null || level === undefined) continue;
    if (level.validatorCompiler !== undefined) validatorCompiler = level.validatorCompiler;
    if (level.serializerCompiler !== undefined) serializerCompiler = level.serializerCompiler;
    if (level.validation?.input !== undefined) input = level.validation.input;
    if (level.validation?.output !== undefined) output = level.validation.output;
    if (level.serializer !== undefined) serializer = level.serializer;
    if (level.codec !== undefined) codec = resolveCodec(codec, level.codec);
    if (level.queueBefore !== undefined) queueBefore = level.queueBefore;
  }
  return { validatorCompiler, serializerCompiler, input, output, serializer, codec, queueBefore };
};

module.exports = {
  SETTING_KEYS,
  EMPTY_SETTINGS,
  PAYLOAD_PARTS,
  CARRIERS,
  queuePlaceOf,
  isMethodLike,
  settingsOf,
  overlay,
  resolveSettings,
};
