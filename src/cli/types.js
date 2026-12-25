'use strict';

// `wrpc types <url> --out api.d.ts` — the codegen half of F6.
//
// A running server already describes itself: `system/introspect` answers with
// { unitKey: { method: { access, kind?, meta?, signature? } } }. This turns
// that into the same shape of interface a user would otherwise hand-write for
// `connect<Api>()`, so the two halves of the typed client meet in the middle:
// hand-write the contract when you want exact types, generate it when you do
// not want to write it at all.
//
// The generated types are only as precise as the `signature` descriptors the
// router carries. That is deliberate — the descriptor is a coarse, closed
// format (see TYPE_NAMES) rather than an open schema language, because every
// byte of it arrives over the network and ends up inside a file the user
// compiles. Nothing from the wire is ever interpolated verbatim: names are
// quoted through quoteKey() and types are matched against an allowlist.

const { writeFile } = require('node:fs/promises');
const { utf8Schema } = require('../protoarray/payloads.js');

const DEFAULT_INTERFACE = 'Api';
const DEFAULT_PACKAGE = '@alexify/wrpc';
const MARKER = 'SubscriptionContract';
// How long a server has to answer, headers and body, and how much it may say:
// an introspection is a few hundred kilobytes for a large API.
const DEFAULT_TIMEOUT = 30_000;
const MAX_ANSWER = 64 * 1024 * 1024;

// A descriptor is data, not code: only these names may reach the output, and
// anything else degrades to `unknown` with a warning. JSON has no Date, so
// neither does this list.
const TYPE_NAMES = new Set(['string', 'number', 'boolean', 'unknown', 'any', 'object', 'null', 'never']);

// A hostile (or generated-from-a-cycle) descriptor must not be able to blow
// the stack or the output size.
const MAX_DEPTH = 8;

const IDENTIFIER = /^[A-Za-z_$][A-Za-z0-9_$]*$/;
// 'string', 'number[]', 'boolean[][]' — a base name plus array suffixes.
const TYPE_REF = /^([A-Za-z]+)((?:\[\])*)$/;

const USAGE = `wrpc types <url> [options]

Generates a TypeScript contract interface from a running wrpc server, for use
with connect<Api>(url).

Arguments:
  <url>                 The server's wrpc endpoint, e.g. http://localhost:8000/api

Options:
  --out <path>          Write the declaration file here; '-' writes to stdout
  --units <a,b>         Only these units (repeatable, or comma-separated)
  --interface <name>    Name of the generated interface (default: ${DEFAULT_INTERFACE})
  --package <specifier> Where to import ${MARKER} from (default: ${DEFAULT_PACKAGE})
  --schema <path>       Also write the raw introspection as a module for
                        client.use(); '-' writes to stdout (fed by the same
                        fetch as the types)
  --openapi <path>      Also write an OpenAPI 3 document projected from the
                        procedures that declare an 'http' mapping; '-' writes
                        to stdout (same fetch again)
  --protoarray <path>   Also write the protoarray codecs of the payloads the
                        server types (introspection: { snapshots: true }), a
                        standalone module whose \`contract\` is what
                        protoarrayCodec({ contract }) takes; protoarray is
                        resolved from this project
  --format <cjs|esm>    Module format for --schema and --protoarray (default: cjs)
  --timeout <ms>        Give up on a server that has not answered in full by
                        then (default: ${DEFAULT_TIMEOUT})
  -h, --help            Show this help
  -v, --version         Show the wrpc version

Examples:
  wrpc types http://localhost:8000/api --out api.d.ts
  wrpc types http://localhost:8000/api --units chat,auth.v1 --out src/api.d.ts
  wrpc types http://localhost:8000/api --out api.d.ts --schema api.static.js
  wrpc types http://localhost:8000/api --out api.d.ts --protoarray api.codec.js
  wrpc types http://localhost:8000/api --out -`;

// What goes to the terminal carries text the SERVER chose — a unit name, a
// type name, an error message — and a terminal obeys what it is sent: an
// escape sequence recolours, retitles or rewrites what is on screen, a line
// break starts a line this command never wrote. Control characters are
// printed as their escapes, and one message is bounded. `lines` keeps the
// line breaks of a stack trace, which is this process's own text.
const CONTROL = /\p{Cc}|\u2028|\u2029/gu;
const MAX_LINE = 2048;

// argv

const FLAGS_WITH_VALUE = new Set([
  '--out',
  '--units',
  '--interface',
  '--package',
  '--schema',
  '--format',
  '--openapi',
  '--protoarray',
  '--timeout',
]);

// The wire error object every non-2xx wrpc answer carries.
const OPENAPI_ERROR_SCHEMA = {
  type: 'object',
  properties: {
    message: { type: 'string' },
    code: { type: 'number' },
    details: {},
  },
  required: ['message', 'code'],
};

// the server

const INTROSPECT = 'system/introspect';
const escaped = (char) => `\\u${char.charCodeAt(0).toString(16).padStart(4, '0')}`;
const printable = (text, lines = false) => {
  const cut = text.length > MAX_LINE ? `${text.slice(0, MAX_LINE)}…` : text;
  return cut.replace(CONTROL, (char) => (lines && char === '\n' ? char : escaped(char)));
};

const append = (target, items) => {
  for (let i = 0; i < items.length; i++) target.push(items[i]);
};

const fail = (message) => {
  throw new CliError(message);
};

const toStdout = (target) => (target === '-' ? 1 : 0);

const parseArgs = (argv) => {
  const options = {
    units: [],
    interfaceName: DEFAULT_INTERFACE,
    packageName: DEFAULT_PACKAGE,
    timeout: DEFAULT_TIMEOUT,
  };
  const positional = [];
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') return { help: true };
    if (arg === '--version' || arg === '-v') return { version: true };
    // Everything after '--' is positional, even if it looks like a flag.
    if (arg === '--') {
      for (let n = i + 1; n < argv.length; n++) positional.push(argv[n]);
      break;
    }
    if (FLAGS_WITH_VALUE.has(arg)) {
      const value = argv[i + 1];
      // A missing value must not silently swallow the next flag: `--out --units x`
      // would otherwise write a file called '--units'. A bare '-' is the one
      // dash-leading value that IS a value — it means stdout.
      if (value === undefined || (value.startsWith('-') && value !== '-')) fail(`${arg} requires a value`);
      i++;
      if (arg === '--out') options.out = value;
      else if (arg === '--units') {
        const names = value.split(',');
        for (let n = 0; n < names.length; n++) options.units.push(names[n].trim());
      } else if (arg === '--interface') options.interfaceName = value;
      else if (arg === '--schema') options.schema = value;
      else if (arg === '--openapi') options.openapi = value;
      else if (arg === '--protoarray') options.protoarray = value;
      else if (arg === '--format') options.format = value;
      else if (arg === '--timeout') options.timeout = Number(value);
      else options.packageName = value;
      continue;
    }
    if (arg.startsWith('-') && arg !== '-') fail(`Unknown option ${arg}`);
    positional.push(arg);
  }
  const command = positional[0];
  const url = positional[1];
  if (!command) fail('Missing command. Try `wrpc types <url> --out api.d.ts`.');
  if (command !== 'types') fail(`Unknown command '${command}'. The only command is 'types'.`);
  if (!url) fail('Missing <url>. Try `wrpc types http://localhost:8000/api --out api.d.ts`.');
  if (positional.length > 2) fail(`Unexpected argument '${positional[2]}'`);
  if (!options.out) fail("Missing --out <path>. Use '--out -' to write to stdout.");
  // An empty --units would filter every unit away and generate an empty
  // interface, which looks like a working run and is not one.
  if (options.units.includes('')) fail('--units must not contain an empty unit name');
  if (!IDENTIFIER.test(options.interfaceName)) {
    fail(`--interface must be a valid TypeScript identifier, got '${options.interfaceName}'`);
  }
  // What setTimeout takes: past 2^31 - 1 it fires at once, with a warning.
  if (!Number.isInteger(options.timeout) || options.timeout < 1 || options.timeout >= 2 ** 31) {
    fail('--timeout must be a whole number of milliseconds, 1 or more');
  }
  if (options.format !== undefined) {
    if (options.schema === undefined && options.protoarray === undefined) {
      fail('--format only applies to --schema and --protoarray');
    }
    if (options.format !== 'cjs' && options.format !== 'esm') {
      fail(`--format must be 'cjs' or 'esm', got '${options.format}'`);
    }
  }
  // Two artifacts cannot share one stdout: the result would be a .d.ts and a
  // module concatenated into something that is neither.
  const stdouts =
    toStdout(options.out) + toStdout(options.schema) + toStdout(options.openapi) + toStdout(options.protoarray);
  if (stdouts > 1) fail("only one of --out, --schema, --openapi and --protoarray may write to stdout ('-')");
  if ((options.schema !== undefined || options.protoarray !== undefined) && options.format === undefined) {
    options.format = 'cjs';
  }
  return { ...options, url };
};

// rendering

/**
 * Bare when it is an identifier, a quoted string literal otherwise. The
 * escaping is JSON.stringify's — that is what makes a name arriving from the
 * wire safe to put in a file — and the quotes are then downgraded to single
 * ones to match the rest of the codebase whenever nothing needed escaping.
 * (Nothing needed escaping exactly when the body holds no backslash: a `"`
 * would have become `\"`, a newline `\n`.)
 */
const quoteKey = (name) => {
  if (IDENTIFIER.test(name)) return name;
  const quoted = JSON.stringify(name);
  const body = quoted.slice(1, -1);
  return body.includes('\\') || body.includes("'") ? quoted : `'${body}'`;
};

// A comment is the one place free-form text (meta.description, the source URL)
// reaches the output, so it must not be able to close the comment or start a
// new line of code.
const commentText = (text) =>
  `${text}`
    .replace(/\*\//g, '* /')
    // Matching control characters is the entire point: a newline (or a line
    // separator, which JSON does not escape) would end the comment and turn
    // whatever follows into code.
    // eslint-disable-next-line no-control-regex
    .replace(/[\u0000-\u001f\u007f\u2028\u2029]+/g, ' ')
    .trim();

/** The endpoint, with any credentials and query string left out of the file. */
const sourceLabel = (url) => {
  try {
    const parsed = new URL(url);
    return commentText(`${parsed.origin}${parsed.pathname}`);
  } catch {
    return commentText(url);
  }
};

const renderTypeName = (text, warn) => {
  const parts = text.split('|');
  const rendered = [];
  for (let i = 0; i < parts.length; i++) {
    const match = TYPE_REF.exec(parts[i].trim());
    if (!match || !TYPE_NAMES.has(match[1])) {
      warn(`unknown type '${text}' in a signature; using 'unknown'`);
      return 'unknown';
    }
    rendered.push(match[1] + match[2]);
  }
  return rendered.join(' | ');
};

const isFieldMap = (value) => typeof value === 'object' && value !== null && !Array.isArray(value);

/**
 * A descriptor shape is a type name ('string', 'number[]', 'string|number'), a
 * one-element array (an array of that shape), or a field map whose keys may end
 * in '?' to mark the field optional.
 */
const renderType = (shape, warn, depth = 0) => {
  if (depth > MAX_DEPTH) {
    warn(`signature nested deeper than ${MAX_DEPTH}; using 'unknown'`);
    return 'unknown';
  }
  if (typeof shape === 'string') return renderTypeName(shape, warn);
  if (Array.isArray(shape)) {
    if (shape.length !== 1) {
      warn("an array in a signature describes an array OF one shape, so it holds exactly one entry; using 'unknown'");
      return 'unknown';
    }
    return `Array<${renderType(shape[0], warn, depth + 1)}>`;
  }
  if (isFieldMap(shape)) {
    const fields = [];
    // Own keys, each read as the own property it is: a descriptor arriving
    // as JSON can carry a '__proto__' key, and JSON.parse makes it an own
    // data property, which a read by that name finds before the prototype.
    const keys = Object.keys(shape);
    for (let i = 0; i < keys.length; i++) {
      const rawKey = keys[i];
      const value = shape[rawKey];
      const optional = rawKey.endsWith('?');
      const name = optional ? rawKey.slice(0, -1) : rawKey;
      if (name === '') {
        warn('a signature field with an empty name was skipped');
        continue;
      }
      fields.push(`${quoteKey(name)}${optional ? '?' : ''}: ${renderType(value, warn, depth + 1)}`);
    }
    // No fields declared means exactly that. Write 'object' for "an object,
    // contents unspecified" — `{}` in TypeScript means "anything but null".
    if (fields.length === 0) return 'Record<string, never>';
    return `{ ${fields.join('; ')} }`;
  }
  warn(`a signature shape must be a type name, an array, or an object, got ${typeof shape}; using 'unknown'`);
  return 'unknown';
};

const signatureOf = (info, target, warn) => {
  const { signature } = info;
  if (signature === undefined || signature === null) return null;
  if (!isFieldMap(signature)) {
    warn(`${target}: signature must be an object; ignoring it`);
    return null;
  }
  return signature;
};

// The typed-event blocks: the introspection's `on` map (inbound handlers)
// becomes the contract's `sends` key — what typed client.sendEvent carries —
// and the declared `emits` map becomes `events`, the listener/responder
// types on the unit emitter. Same allowlisted signature language as calls.
const renderSends = (unitKey, inbound, warn) => {
  if (!isFieldMap(inbound)) {
    warn(`unit '${unitKey}' has a non-object 'on' block; skipped`);
    return [];
  }
  const entries = [];
  for (const name of Object.keys(inbound).toSorted()) {
    const info = inbound[name];
    if (!isFieldMap(info)) continue;
    const signature = signatureOf(info, `${unitKey}/on.${name}`, warn);
    const args = signature?.args === undefined ? 'unknown' : renderType(signature.args, warn);
    entries.push(`    ${quoteKey(name)}: ${args};`);
  }
  if (entries.length === 0) return [];
  return ['  sends: {', ...entries, '  };'];
};

const renderEmits = (unitKey, emits, warn) => {
  if (!isFieldMap(emits)) {
    warn(`unit '${unitKey}' has a non-object 'emits' block; skipped`);
    return [];
  }
  const entries = [];
  for (const name of Object.keys(emits).toSorted()) {
    const descriptor = emits[name];
    if (!isFieldMap(descriptor)) {
      warn(`${unitKey}.emits.${name} is not a descriptor; skipped`);
      continue;
    }
    const data = descriptor.data === undefined ? 'unknown' : renderType(descriptor.data, warn);
    const returns = descriptor.returns === undefined ? 'void' : renderType(descriptor.returns, warn);
    entries.push(`    ${quoteKey(name)}: (data: ${data}) => ${returns};`);
  }
  if (entries.length === 0) return [];
  return ['  events: {', ...entries, '  };'];
};

const renderMethod = (unitKey, method, info, warn) => {
  const target = `${unitKey}/${method}`;
  const signature = signatureOf(info, target, warn);
  const lines = [];
  const description = info.meta?.description;
  if (typeof description === 'string' && description.trim() !== '') {
    lines.push(`  /** ${commentText(description)} */`);
  }
  if (info.kind === 'subscription') {
    if (signature?.returns !== undefined) {
      warn(`${target}: 'returns' means nothing for a subscription (it yields values); use 'data'`);
    }
    // `any` rather than `unknown` for undeclared args: it is what lets both
    // `subscribe()` and `subscribe(args)` compile, which is the honest surface
    // for a subscription whose arguments nobody described.
    const args = signature?.args === undefined ? 'any' : renderType(signature.args, warn);
    const data = signature?.data === undefined ? 'unknown' : renderType(signature.data, warn);
    lines.push(`  ${quoteKey(method)}: ${MARKER}<${args}, ${data}>;`);
    return lines;
  }
  if (signature?.data !== undefined) {
    warn(`${target}: 'data' means nothing for a call (it answers once); use 'returns'`);
  }
  const args = signature?.args === undefined ? 'args?: unknown' : `args: ${renderType(signature.args, warn)}`;
  const returns = signature?.returns === undefined ? 'unknown' : renderType(signature.returns, warn);
  lines.push(`  ${quoteKey(method)}(${args}): Promise<${returns}>;`);
  return lines;
};

/**
 * Introspection -> the text of a .d.ts. Pure: everything it needs is an
 * argument, and every diagnostic goes to `warn`, so it is straightforward to
 * test and impossible for it to write a file by accident.
 */
const renderTypes = (introspection, options = {}) => {
  const { url = '', interfaceName = DEFAULT_INTERFACE, packageName = DEFAULT_PACKAGE, warn = () => {} } = options;
  if (!isFieldMap(introspection)) fail('The server did not answer introspection with an object');
  const units = [];
  let subscriptions = 0;
  // Sorted, so re-running the command produces a byte-identical file and a
  // diff means the server changed.
  for (const unitKey of Object.keys(introspection).toSorted()) {
    const methods = introspection[unitKey];
    if (!isFieldMap(methods)) {
      warn(`unit '${unitKey}' is not an object of methods; skipped`);
      continue;
    }
    const body = [];
    for (const method of Object.keys(methods).toSorted()) {
      // The reserved typed-event blocks, rendered below — never methods.
      if (method === 'on' || method === 'emits') continue;
      const info = methods[method];
      if (!isFieldMap(info)) {
        warn(`${unitKey}/${method} is not a method descriptor; skipped`);
        continue;
      }
      if (info.kind === 'subscription') subscriptions++;
      const rendered = renderMethod(unitKey, method, info, warn);
      for (let n = 0; n < rendered.length; n++) body.push(rendered[n]);
    }
    // Appended one by one, like the methods above: how many events a unit
    // declares is the server's to say, and a spread is an argument list.
    if (methods.emits !== undefined) append(body, renderEmits(unitKey, methods.emits, warn));
    if (methods.on !== undefined) append(body, renderSends(unitKey, methods.on, warn));
    // A unit CAN have no callable methods — one that only declares inbound
    // event handlers (`on: {...}`) introspects as an empty method map. It is
    // still worth emitting: the unit object is an Emitter, which is where its
    // server -> client events arrive.
    if (body.length === 0) {
      units.push(`  ${quoteKey(unitKey)}: Record<string, never>;`);
      continue;
    }
    let indented = '';
    for (let i = 0; i < body.length; i++) indented += `\n  ${body[i]}`;
    units.push(`  ${quoteKey(unitKey)}: {${indented}\n  };`);
  }
  const lines = [
    '// Generated by `wrpc types`. Do not edit — re-run the command instead.',
    `// Source: ${sourceLabel(url)}`,
    '',
  ];
  // Only imported when something needs it: an unused import is noise in a
  // file the user is told not to edit.
  if (subscriptions > 0) lines.push(`import type { ${MARKER} } from '${packageName}';`, '');
  lines.push(`export interface ${interfaceName} {`);
  append(lines, units);
  lines.push('}', '');
  return lines.join('\n');
};

// OpenAPI projection
//
// `introspect()` already carries everything a path item needs — the
// effective `http` mapping (verb, path, status, versioned) and the
// fastify-shaped `schema` parts (params/querystring/body, real JSON
// Schema) — so the OpenAPI document is a mechanical projection, not an
// inference. What the closed shape language is to the .d.ts, JSON.stringify
// is to this file: every wire-sourced value lands as DATA in one JSON
// literal, never as code or as a key outside it.

// ':id' path segments -> '{id}'.
const openApiPath = (path) => {
  const segments = path.split('/');
  for (let i = 0; i < segments.length; i++) {
    if (segments[i].startsWith(':')) segments[i] = `{${segments[i].slice(1)}}`;
  }
  return segments.join('/');
};

const isFieldMapLike = (value) => typeof value === 'object' && value !== null && !Array.isArray(value);

// One schema part with `properties` -> a parameter list (path or query).
const openApiParameters = (part, location, target, warn) => {
  if (!isFieldMapLike(part)) return [];
  const { properties } = part;
  if (!isFieldMapLike(properties)) {
    warn(`${target}: schema.${location === 'path' ? 'params' : 'querystring'} has no properties; skipped`);
    return [];
  }
  const required = Array.isArray(part.required) ? part.required : [];
  const parameters = [];
  for (const name of Object.keys(properties).toSorted()) {
    parameters.push({
      name,
      in: location,
      // Path parameters are always required, whatever the schema says.
      required: location === 'path' ? true : required.includes(name),
      schema: properties[name],
    });
  }
  return parameters;
};

const renderOpenApi = (introspection, options = {}) => {
  const { url = '', warn = () => {} } = options;
  if (!isFieldMap(introspection)) fail('The server did not answer introspection with an object');
  const paths = {};
  let routes = 0;
  for (const unitKey of Object.keys(introspection).toSorted()) {
    const methods = introspection[unitKey];
    if (!isFieldMap(methods)) continue;
    for (const method of Object.keys(methods).toSorted()) {
      if (method === 'on' || method === 'emits') continue;
      const info = methods[method];
      if (!isFieldMap(info) || !isFieldMapLike(info.http)) continue;
      const target = `${unitKey}/${method}`;
      const { http } = info;
      if (typeof http.method !== 'string' || typeof http.path !== 'string' || !http.path.startsWith('/')) {
        warn(`${target}: malformed http mapping; skipped`);
        continue;
      }
      const verb = http.method.toLowerCase();
      const status = typeof http.status === 'number' ? http.status : 200;
      const operation = {
        operationId: target,
        responses: {
          [`${status}`]:
            status === 204 ? { description: 'No content' } : { description: 'The procedure result, as JSON' },
          default: {
            description: 'A wrpc wire error',
            content: { 'application/json': { schema: OPENAPI_ERROR_SCHEMA } },
          },
        },
      };
      const description = info.meta?.description;
      if (typeof description === 'string' && description.trim() !== '') operation.summary = description;
      const schema = isFieldMapLike(info.schema) ? info.schema : {};
      const parameters = [
        ...openApiParameters(schema.params, 'path', target, warn),
        ...openApiParameters(schema.querystring, 'query', target, warn),
      ];
      if (parameters.length > 0) operation.parameters = parameters;
      if (schema.body !== undefined && verb !== 'get' && verb !== 'head') {
        operation.requestBody = {
          required: true,
          content: { 'application/json': { schema: schema.body } },
        };
      }
      const pathKey = openApiPath(http.path);
      // Sorted null-proto container, like renderStatic: a '__proto__' path
      // must land as data.
      const item = Object.hasOwn(paths, pathKey) ? paths[pathKey] : {};
      item[verb] = operation;
      Object.defineProperty(paths, pathKey, { value: item, enumerable: true, writable: true, configurable: true });
      routes++;
    }
  }
  if (routes === 0) warn('no procedure declares an http mapping; the OpenAPI document has no paths');
  const document = {
    openapi: '3.0.3',
    info: {
      title: 'wrpc API',
      description: `Generated by \`wrpc types --openapi\` from ${sourceLabel(url)}. Paths live under the server's basePath.`,
      version: '0.0.0',
    },
    paths,
  };
  return `${JSON.stringify(document, null, 2)}\n`;
};

/**
 * Introspection -> the text of a module exporting it verbatim, for
 * `client.use()`. Pure, like renderTypes. The payload is emitted as one JSON
 * literal, which is what makes a wire-sourced object safe to put in a file:
 * nothing from it is ever interpolated as code. (U+2028/U+2029 inside string
 * literals are valid JS since ES2019, so the raw literal needs no escaping.)
 */
const renderStatic = (introspection, options = {}) => {
  const { url = '', format = 'cjs', warn = () => {} } = options;
  if (!isFieldMap(introspection)) fail('The server did not answer introspection with an object');
  // Sorted into a fresh null-prototype object (a '__proto__' unit key must
  // land as data, not as a prototype), so re-running the command produces a
  // byte-identical file and a diff means the server changed.
  const sorted = { __proto__: null };
  for (const unitKey of Object.keys(introspection).toSorted()) {
    const methods = introspection[unitKey];
    if (!isFieldMap(methods)) {
      warn(`unit '${unitKey}' is not an object of methods; skipped`);
      continue;
    }
    const unit = { __proto__: null };
    for (const method of Object.keys(methods).toSorted()) unit[method] = methods[method];
    sorted[unitKey] = unit;
  }
  const json = JSON.stringify(sorted, null, 2);
  const header = [
    '// Generated by `wrpc types --schema`. Do not edit — re-run the command instead.',
    `// Source: ${sourceLabel(url)}`,
  ];
  if (format === 'esm') return [...header, `export default ${json};`, ''].join('\n');
  return ["'use strict';", '', ...header, `module.exports = ${json};`, ''].join('\n');
};

// The payloads a server types, as introspection's snapshots name them
// (protocol.md#typed-payloads): `[key, snapshot]`, sorted, so a re-run
// writes the same file.
const payloadSnapshots = (introspection) => {
  const found = [];
  const add = (key, snapshot) => {
    if (snapshot !== null && typeof snapshot === 'object') found.push([key, snapshot]);
  };
  // An `on` or `emits` map: its events' snapshots.
  const events = (unitKey, kind, info) => {
    for (const event of Object.keys(info)) {
      const snapshots = info[event]?.snapshots;
      if (!isFieldMap(snapshots)) continue;
      if (kind === 'on') add(`o:${unitKey}/${event}`, snapshots.args);
      else {
        add(`e:${unitKey}/${event}`, snapshots.data);
        add(`q:${unitKey}/${event}`, snapshots.returns);
      }
    }
  };
  for (const unitKey of Object.keys(introspection)) {
    const methods = introspection[unitKey];
    if (!isFieldMap(methods)) continue;
    for (const name of Object.keys(methods)) {
      const info = methods[name];
      if (!isFieldMap(info)) continue;
      if (name === 'on' || name === 'emits') {
        events(unitKey, name, info);
        continue;
      }
      if (!isFieldMap(info.snapshots)) continue;
      add(`a:${unitKey}/${name}`, info.snapshots.args);
      add(`r:${unitKey}/${name}`, info.snapshots.result);
      add(`d:${unitKey}/${name}`, info.snapshots.data);
    }
  }
  return found.toSorted((a, b) => (a[0] < b[0] ? -1 : 1));
};

// An export name for a payload key: `a:users/hello` is `a_users_hello`,
// a name that would repeat one numbered.
const exportNames = (keys) => {
  const names = [];
  const taken = new Set();
  for (const key of keys) {
    const base = key.replace(/[^A-Za-z0-9_$]/g, '_');
    let name = base;
    for (let n = 2; taken.has(name); n++) name = `${base}_${n}`;
    taken.add(name);
    names.push(name);
  }
  return names;
};

/**
 * The protoarray codecs of the payloads a server types, as one standalone
 * module of protoarray's `inline` runtime (both wires), and `contract` — the
 * schemas by payload key, what `protoarrayCodec({ contract })` takes.
 * `protoarray`: `{ Schema, toSource }` of the project's protoarray.
 */
const renderProtoarray = (introspection, options = {}) => {
  const { url = '', format = 'cjs', protoarray } = options;
  if (!isFieldMap(introspection)) fail('The server did not answer introspection with an object');
  const found = payloadSnapshots(introspection);
  if (found.length === 0) {
    fail('The introspection carries no payload snapshots: set introspection: { snapshots: true } on the server');
  }
  const keys = [];
  for (const entry of found) keys.push(entry[0]);
  const names = exportNames(keys);
  const schemas = {};
  for (let i = 0; i < found.length; i++) {
    try {
      schemas[names[i]] = utf8Schema(protoarray, found[i][1]);
    } catch (cause) {
      fail(`protoarray cannot read the schema of ${found[i][0]}: ${cause?.message ?? cause}`);
    }
  }
  const source = protoarray.toSource(schemas, { runtime: 'inline', binary: true, format }).trimEnd();
  const header = [
    '// Generated by `wrpc types --protoarray` with protoarray toSource. Do not edit — re-run the command instead.',
    `// Source: ${sourceLabel(url)}`,
  ];
  const contract = ['Object.freeze({'];
  if (format === 'esm') {
    // The module's own exports name its schemas by local bindings: the
    // contract points at the same ones.
    const exported = /export \{([^}]*)\}/.exec(source);
    const locals = new Map();
    for (const pair of exported === null ? [] : exported[1].split(',')) {
      const parts = pair.trim().split(/\s+as\s+/);
      if (parts.length === 2) locals.set(parts[1], parts[0]);
    }
    for (let i = 0; i < keys.length; i++) contract.push(`  ${JSON.stringify(keys[i])}: ${locals.get(names[i])},`);
    contract.push('});');
    return [...header, source, `export const contract = ${contract.join('\n')}`, ''].join('\n');
  }
  for (let i = 0; i < keys.length; i++) contract.push(`  ${JSON.stringify(keys[i])}: module.exports.${names[i]},`);
  contract.push('});');
  return [...header, source, `module.exports.contract = ${contract.join('\n')}`, ''].join('\n');
};

// The project's protoarray, from where the command runs: the codecs are
// written by the version the application installed, never one of wRPC's.
const projectProtoarray = (cwd) => {
  try {
    const resolve = (name) => require.resolve(name, { paths: [cwd] });
    const { Schema } = require(resolve('@alexify/protoarray'));
    const { toSource } = require(resolve('@alexify/protoarray/standalone'));
    return { Schema, toSource };
  } catch {
    return fail('--protoarray needs @alexify/protoarray installed in this project');
  }
};

// The answer, read under a cap: how long it is belongs to whoever answered.
// A Response with no readable body (a fetch that is not the platform's) is
// read whole, as before.
const readAnswer = async (response, url) => {
  const reader = response.body?.getReader?.();
  if (reader === undefined) return response.text();
  const decoder = new TextDecoder();
  let text = '';
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.length;
    if (size > MAX_ANSWER) {
      // The cap is what is reported; a cancel that fails changes nothing.
      await reader.cancel().catch(() => {});
      fail(`${url} answered more than ${MAX_ANSWER} bytes; that is not an introspection`);
    }
    text += decoder.decode(value, { stream: true });
  }
  return text + decoder.decode();
};

const fetchIntrospection = async (url, units, doFetch, timeout = DEFAULT_TIMEOUT) => {
  // `introspect` treats anything but an array as "no filter", which is what an
  // empty object says here — an empty ARRAY would filter every unit away.
  const args = units.length > 0 ? units : {};
  const body = JSON.stringify({ type: 'call', id: '1', method: INTROSPECT, args });
  // One deadline over the whole exchange — the headers AND the body: a
  // server that accepts and then says nothing used to hold the command (and
  // the CI job it runs in) for as long as the socket lived.
  const signal = AbortSignal.timeout(timeout);
  const late = (error) => {
    if (signal.aborted) fail(`${url} did not answer within ${timeout} ms`);
    fail(`Cannot reach ${url}: ${error?.message ?? error}`);
  };
  let response = null;
  try {
    response = await doFetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body,
      signal,
    });
  } catch (error) {
    late(error);
  }
  if (!response.ok) fail(`${url} answered ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`);
  let text = '';
  try {
    text = await readAnswer(response, url);
  } catch (error) {
    if (error instanceof CliError) throw error;
    late(error);
  }
  let packet = null;
  try {
    packet = JSON.parse(text);
  } catch {
    fail(`${url} answered something that is not JSON`);
  }
  if (packet?.error) {
    const { message = 'unknown error', code = 500 } = packet.error;
    fail(`${INTROSPECT} was refused with ${code}: ${message}`);
  }
  if (packet?.type !== 'callback') fail(`${url} answered '${packet?.type}' instead of a callback`);
  return packet.result;
};

// entry point

/**
 * Everything the CLI touches beyond argv is injected, so the whole command is
 * testable in-process: no stdout, no network, no filesystem.
 */
const main = async (argv, io = {}) => {
  const {
    // The terminal of the `wrpc` command, an app around the library. Looked up
    // at call time, and the console rather than process.stdout.write: it
    // swallows the EPIPE of `wrpc types … --out - | head`.
    // oxlint-disable-next-line no-console
    log = (text) => void console.log(text),
    // oxlint-disable-next-line no-console
    error = (text) => void console.error(text),
    fetch: doFetch = globalThis.fetch,
    write = writeFile,
    version = () => require('../../package.json').version,
    protoarray = null,
    cwd = process.cwd(),
  } = io;
  try {
    const options = parseArgs(argv);
    if (options.help) {
      log(USAGE);
      return 0;
    }
    if (options.version) {
      log(version());
      return 0;
    }
    const introspection = await fetchIntrospection(options.url, options.units, doFetch, options.timeout);
    const warn = (message) => void error(`wrpc types: ${printable(message)}`);
    const text = renderTypes(introspection, { ...options, warn });
    const emit = async (target, content) => {
      if (target === '-') return void log(content.replace(/\n$/, ''));
      try {
        await write(target, content);
      } catch (cause) {
        // A mistyped path is the commonest way this fails; ENOENT with a
        // stack is not the answer to "that directory does not exist".
        fail(`Cannot write ${target}: ${cause?.message ?? cause}`);
      }
    };
    await emit(options.out, text);
    // One fetch feeds both artifacts: the schema module is the same
    // introspection the types were rendered from, verbatim.
    if (options.schema !== undefined) {
      await emit(options.schema, renderStatic(introspection, { ...options, warn }));
    }
    if (options.openapi !== undefined) {
      await emit(options.openapi, renderOpenApi(introspection, { ...options, warn }));
    }
    if (options.protoarray !== undefined) {
      const lib = protoarray ?? projectProtoarray(cwd);
      await emit(options.protoarray, renderProtoarray(introspection, { ...options, protoarray: lib }));
    }
    return 0;
  } catch (cause) {
    if (cause instanceof CliError) {
      error(`wrpc types: ${printable(cause.message)}`);
      return 1;
    }
    error(`wrpc types: ${printable(String(cause?.stack ?? cause), true)}`);
    return 1;
  }
};

// What the command refuses: a bad argument, an answer it cannot use. The
// shim in bin/wrpc.js prints the message and exits 1.
class CliError extends Error {
  constructor(message, options = {}) {
    super(message, options);
    this.name = 'CliError';
    this.code = 'ALX_ERR_CLI';
  }
}

module.exports = {
  DEFAULT_TIMEOUT,
  MAX_ANSWER,
  TYPE_NAMES,
  MAX_DEPTH,
  USAGE,
  parseArgs,
  quoteKey,
  renderType,
  renderTypes,
  renderOpenApi,
  renderStatic,
  renderProtoarray,
  fetchIntrospection,
  main,
  CliError,
};
