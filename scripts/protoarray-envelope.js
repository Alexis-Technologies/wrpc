'use strict';

// The envelope of the protoarray packet codec (@alexify/wrpc/protoarray),
// generated: every version of it, as metaschema snapshots, into
// src/protoarray/snapshots.js, and their codecs as one standalone module of
// protoarray's `inline` runtime — the text wire and the binary one — into
// src/protoarray/envelope.js, which needs neither library at run time.
//
//   node scripts/protoarray-envelope.js           write both files
//   node scripts/protoarray-envelope.js --check   exit 1 when they differ
//
// A version is a list of packet kinds, each a union branch picked by
// `type`. The envelope evolves by appending: a new version may add a branch
// at the end of the union or a field at the end of a branch, never move,
// rename or retype one (tests/protoarray/envelope.test.js holds each version
// to the one before it with protoarray's ./evolve), so the two ends of a
// connection pick the newest version both know (`select` in
// src/protoarray/index.js) and every older version stays readable. The
// text envelope carries a packet's payload in its branch (`args`, `result`,
// `data`, a `json` slot); the binary one leaves it out — a binary frame
// writes it after the envelope as UTF-8, where protoarray's binary wire
// would write a string past 21 characters as UTF-16.
//
// A kind that carries a payload has a second tag, its name with `~`: the
// same branch, with the payload written by the schema of the procedure,
// event or answer it belongs to (typed payloads, src/protoarray/payloads.js).

const fs = require('node:fs');
const path = require('node:path');
const { Schema } = require('@alexify/protoarray');
const { toSource } = require('@alexify/protoarray/standalone');
const { Schema: Definition } = require('@alexify/metaschema');
const { version: PROTOARRAY_VERSION } = require('@alexify/protoarray/package.json');

const ROOT = path.join(__dirname, '..');
const SNAPSHOTS_FILE = path.join(ROOT, 'src/protoarray/snapshots.js');
const ENVELOPE_FILE = path.join(ROOT, 'src/protoarray/envelope.js');

// The fields of a kind, in wire order: a payload field is marked, and
// dropped from the binary envelope.
const PAYLOAD = Symbol('payload');
const TRACE = { 'tp?': 'string', 'ts?': 'string', 'auth?': 'string' };

// Version 1 — the packets of wRPC 4.0 (docs/reference/protocol.md#packets).
const V1 = [
  {
    type: ['call', 'call~'],
    fields: { id: 'json', method: 'string', args: PAYLOAD, meta: 'json', 'timeout?': 'number', ...TRACE },
  },
  { type: ['callback', 'callback~'], fields: { id: 'json', result: PAYLOAD, error: 'json' } },
  { type: ['event', 'event~'], fields: { name: 'string', data: PAYLOAD, id: 'json', meta: 'json', ...TRACE } },
  {
    type: ['subscribe', 'subscribe~'],
    fields: { id: 'json', method: 'string', args: PAYLOAD, lastEventId: 'json', meta: 'json', ...TRACE },
  },
  { type: ['data', 'data~'], fields: { id: 'json', data: PAYLOAD, eventId: 'json' } },
  { type: ['end'], fields: { id: 'json', error: 'json' } },
  { type: ['unsubscribe', 'cancel'], fields: { id: 'json' } },
  {
    type: ['stream'],
    fields: {
      id: 'json',
      'name?': 'string',
      'size?': 'number',
      'status?': 'string',
      'limit?': 'number',
      'cancel?': 'boolean',
      'pace?': 'boolean',
    },
  },
  { type: ['ping', 'pong'], fields: { enc: 'json', 'v?': 'number', 'pace?': 'boolean', pt: 'json' } },
];

// Oldest first: the index is the version, the last one the newest.
const VERSIONS = [V1];

// The envelope a room's event crosses the backplane in, between the
// instances of one fleet (src/rpc/rooms.js): text only — a backplane
// carries strings — under the `wrpc-pa:<id>:` marker. `typed`: the data is
// the wire of the event's `emits` schema.
const BROADCAST_V1 = {
  v: 'number',
  instance: 'string',
  epoch: 'json',
  seq: 'number',
  rooms: 'json',
  name: 'string',
  data: 'json',
  'unreliable?': 'boolean',
  'typed?': 'boolean',
};
const BROADCASTS = [BROADCAST_V1];

const definitionOf = (kinds, form) => {
  const union = [];
  for (const { type, fields } of kinds) {
    const branch = { Struct: {}, type: { enum: type } };
    for (const [key, kind] of Object.entries(fields)) {
      if (kind !== PAYLOAD) branch[key] = kind;
      else if (form === 'text') branch[key] = 'json';
    }
    union.push(branch);
  }
  return new Definition(form === 'text' ? 'Packet' : 'Envelope', { union, discriminator: 'type' });
};

// The binary envelope writes its long strings — a uuid id, a JWT, a long
// method name — as UTF-8 where the protoarray that writes the module has the
// option (`strings: 'utf8'`, 3.1): every reader reads both forms, so the
// envelope's bytes change and its id does not.
const BINARY_OPTIONS = (() => {
  try {
    Schema.from(new Definition('Probe', { a: 'string' }).toSnapshot(), { strings: 'utf8' });
    return { strings: 'utf8' };
  } catch {
    return {};
  }
})();

const build = () => {
  const history = { text: [], binary: [], broadcast: [] };
  const schemas = {};
  for (const kinds of VERSIONS) {
    for (const form of ['text', 'binary']) {
      const definition = definitionOf(kinds, form);
      const snapshot = definition.toSnapshot();
      const schema = Schema.from(snapshot, form === 'binary' ? BINARY_OPTIONS : {});
      history[form].push({ id: schema.id, snapshot });
      schemas[`${form[0]}${schema.id}`] = schema;
    }
  }
  for (const fields of BROADCASTS) {
    const snapshot = new Definition('Broadcast', fields).toSnapshot();
    const schema = Schema.from(snapshot);
    history.broadcast.push({ id: schema.id, snapshot });
    schemas[`r${schema.id}`] = schema;
  }
  const header = [
    `// Generated by scripts/protoarray-envelope.js with @alexify/protoarray ${PROTOARRAY_VERSION} — do not edit.`,
    '// Run `node scripts/protoarray-envelope.js` after changing the envelope there.',
  ];
  const snapshots = [
    "'use strict';",
    '',
    ...header,
    '// Every version of the envelope, oldest first, as the metaschema snapshot',
    '// protoarray reads it from (`Schema.from(snapshot)`) and the id it has.',
    '',
    `module.exports = ${JSON.stringify(history, null, 2)};`,
    '',
  ].join('\n');
  // The module protoarray writes for the `inline` runtime: its codecs and
  // the closed kernels they run on (MIT, @alexify/protoarray), no require.
  // Not wRPC's source — kept out of lint, format and coverage.
  const source = toSource(schemas, { runtime: 'inline', binary: true, format: 'cjs' });
  const envelope = [
    "'use strict';",
    '',
    ...header,
    '// The standalone codecs of every envelope version (`t<id>` text, `b<id>` binary,',
    "// `r<id>` the backplane's),",
    '// written by protoarray toSource({ runtime: "inline", binary: true }): MIT,',
    '// (c) Alexis Technologies, https://github.com/Alexis-Technologies/protoarray',
    '/* c8 ignore start */',
    source.trimEnd(),
    '/* c8 ignore stop */',
    '',
  ].join('\n');
  return { snapshots, envelope };
};

const main = () => {
  const { snapshots, envelope } = build();
  if (process.argv.includes('--check')) {
    const same = (file, text) => fs.existsSync(file) && fs.readFileSync(file, 'utf8') === text;
    const stale = [];
    if (!same(SNAPSHOTS_FILE, snapshots)) stale.push(path.relative(ROOT, SNAPSHOTS_FILE));
    if (!same(ENVELOPE_FILE, envelope)) stale.push(path.relative(ROOT, ENVELOPE_FILE));
    if (stale.length > 0) {
      console.error(`stale: ${stale.join(', ')} — run node scripts/protoarray-envelope.js`);
      process.exitCode = 1;
    }
    return;
  }
  fs.writeFileSync(SNAPSHOTS_FILE, snapshots);
  fs.writeFileSync(ENVELOPE_FILE, envelope);
};

if (require.main === module) main();

module.exports = { VERSIONS, BROADCASTS, PAYLOAD, build };
