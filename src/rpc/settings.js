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
// `hooks`, `auth`, `emits` and `consumes`. `codec` is the packet codec's
// (4.1): reserved now, so that its arrival changes nothing a 4.0
// definition could already mean.
const SETTING_KEYS = Object.freeze(['validatorCompiler', 'serializerCompiler', 'validation', 'serializer', 'codec']);

const EMPTY_SETTINGS = Object.freeze({});

// What a level with nothing set resolves to: input validated, output not
// (a serializer, when one is compiled, is what shapes a result), and the
// serializer used wherever a schema and a compiler give one.
const DEFAULTS = Object.freeze({
  validatorCompiler: null,
  serializerCompiler: null,
  input: true,
  output: false,
  serializer: true,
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
 * key out where the bag uses it for something else (a host's packet codec).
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
  if (codec && source.codec !== undefined) {
    throw new ConfigError(
      `${label}: codec is reserved for the packet codec's settings (wRPC 4.1) and takes no value yet`,
    );
  }
  const validatorCompiler = compilerOf(source.validatorCompiler, 'validatorCompiler', label);
  const serializerCompiler = compilerOf(source.serializerCompiler, 'serializerCompiler', label);
  const validation = validationOf(source.validation, label);
  const serializer = flagOf(source.serializer, 'serializer', label);
  if (
    validatorCompiler === undefined &&
    serializerCompiler === undefined &&
    validation === undefined &&
    serializer === undefined
  ) {
    return EMPTY_SETTINGS;
  }
  const settings = {};
  if (validatorCompiler !== undefined) settings.validatorCompiler = validatorCompiler;
  if (serializerCompiler !== undefined) settings.serializerCompiler = serializerCompiler;
  if (validation !== undefined) settings.validation = validation;
  if (serializer !== undefined) settings.serializer = serializer;
  return Object.freeze(settings);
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
  return Object.freeze(merged);
};

/**
 * The effective settings of one procedure or event: `levels` top first —
 * host, router(s), unit, the procedure's own — each field from the last
 * level that set it, the defaults under all of them.
 */
const resolveSettings = (levels) => {
  let { validatorCompiler, serializerCompiler, input, output, serializer } = DEFAULTS;
  for (let i = 0; i < levels.length; i++) {
    const level = levels[i];
    if (level === EMPTY_SETTINGS || level === null || level === undefined) continue;
    if (level.validatorCompiler !== undefined) validatorCompiler = level.validatorCompiler;
    if (level.serializerCompiler !== undefined) serializerCompiler = level.serializerCompiler;
    if (level.validation?.input !== undefined) input = level.validation.input;
    if (level.validation?.output !== undefined) output = level.validation.output;
    if (level.serializer !== undefined) serializer = level.serializer;
  }
  return { validatorCompiler, serializerCompiler, input, output, serializer };
};

module.exports = { SETTING_KEYS, EMPTY_SETTINGS, isMethodLike, settingsOf, overlay, resolveSettings };
